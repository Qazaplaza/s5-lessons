import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python_operator import PythonOperator

log = logging.getLogger(__name__)

def load_cdm_courier_ledger():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    
    # Вся бизнес логика расчёта вознаграждений курьерам в одном запросе (я разбил его на логические блоки CTE):
    sql_query = """
        -- 1. Считаем репльную стоимость каждого заказа (сумма по всем продуктам):
        WITH order_sums AS (
            SELECT order_id, SUM(total_sum) AS order_total_sum
            FROM dds.fct_product_sales
            GROUP BY order_id
        ),
        
        -- 2. Собираем единую плоскую таблицусо всеми нужными данными по заказам и доставкам:
        courier_orders AS (
            SELECT
                c.courier_id AS courier_str_id,
                c.courier_name,
                t.year AS settlement_year,
                t.month AS settlement_month,
                d.order_id,
                os.order_total_sum,
                d.rate,
                d.tip_sum
            FROM dds.dm_deliveries d
            JOIN dds.dm_couriers c ON d.courier_id = c.id
            JOIN dds.dm_orders o ON d.order_id = o.id
            JOIN dds.dm_timestamps t ON o.timestamp_id = t.id
            JOIN order_sums os ON o.id = os.order_id
            WHERE o.order_status = 'CLOSED'
        ),
        
        -- 3. Считаем ежемесячную статистику по каждому курьеру, включая средний рейтинг:
        courier_monthly_stats AS (
            SELECT
                courier_str_id,
                courier_name,
                settlement_year,
                settlement_month,
                COUNT(order_id) AS orders_count,
                SUM(order_total_sum) AS orders_total_sum,
                AVG(rate)::numeric(14,5) AS rate_avg,
                SUM(tip_sum) AS courier_tips_sum
            FROM courier_orders
            GROUP BY courier_str_id, courier_name, settlement_year, settlement_month
        ),
        
        -- 4. Считаем выплату за каждый заказ на основе среднего рейтинга за месяц:
        calculated_rewards AS (
            SELECT
                co.courier_str_id,
                co.settlement_year,
                co.settlement_month,
                CASE
                    WHEN cms.rate_avg < 4 THEN GREATEST(co.order_total_sum * 0.05, 100.0)
                    WHEN cms.rate_avg >= 4 AND cms.rate_avg < 4.5 THEN GREATEST(co.order_total_sum * 0.07, 150.0)
                    WHEN cms.rate_avg >= 4.5 AND cms.rate_avg < 4.9 THEN GREATEST(co.order_total_sum * 0.08, 175.0)
                    WHEN cms.rate_avg >= 4.9 THEN GREATEST(co.order_total_sum * 0.10, 200.0)
                END AS order_reward
            FROM courier_orders co
            JOIN courier_monthly_stats cms
                ON co.courier_str_id = cms.courier_str_id
                AND co.settlement_year = cms.settlement_year
                AND co.settlement_month = cms.settlement_month
        ),
        
        -- 5. Суммируем выплаты за заказы по месяцам
        courier_order_sum_agg AS (
            SELECT
                courier_str_id,
                settlement_year,
                settlement_month,
                SUM(order_reward) AS courier_order_sum
            FROM calculated_rewards
            GROUP BY courier_str_id, settlement_year, settlement_month
        )
        
        -- 6. Собираем финальную витрину и делаем UPSERT:
        INSERT INTO cdm.dm_courier_ledger (
            courier_id,
            courier_name,
            settlement_year,
            settlement_month,
            orders_count,
            orders_total_sum,
            rate_avg,
            order_processing_fee,
            courier_order_sum,
            courier_tips_sum,
            courier_reward_sum
        )
        SELECT
            cms.courier_str_id,
            cms.courier_name,
            cms.settlement_year,
            cms.settlement_month,
            cms.orders_count,
            cms.orders_total_sum,
            cms.rate_avg,
            cms.orders_total_sum * 0.25 AS order_processing_fee,
            cosa.courier_order_sum,
            cms.courier_tips_sum,
            cosa.courier_order_sum + (cms.courier_tips_sum * 0.95) AS courier_reward_sum
        FROM courier_monthly_stats cms
        JOIN courier_order_sum_agg cosa
            ON cms.courier_str_id = cosa.courier_str_id
            AND cms.settlement_year = cosa.settlement_year
            AND cms.settlement_month = cosa.settlement_month
            
        ON CONFLICT (courier_id, settlement_year, settlement_month) DO UPDATE SET
            orders_count = EXCLUDED.orders_count,
            orders_total_sum = EXCLUDED.orders_total_sum,
            rate_avg = EXCLUDED.rate_avg,
            order_processing_fee = EXCLUDED.order_processing_fee,
            courier_order_sum = EXCLUDED.courier_order_sum,
            courier_tips_sum = EXCLUDED.courier_tips_sum,
            courier_reward_sum = EXCLUDED.courier_reward_sum;
    """
    
    with dwh_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql_query)
        conn.commit()
        log.info("Витрина cdm.dm_courier_ledger успешно обновлена!")

with DAG(
    dag_id='cdm_courier_ledger_load',
    schedule_interval='*/15 * * * *',
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5)
    }
) as dag:
    
    load_cdm_courier_ledger_task = PythonOperator(
        task_id='load_cdm_courier_ledger',
        python_callable=load_cdm_courier_ledger
    )
