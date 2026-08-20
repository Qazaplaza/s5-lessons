import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python_operator import PythonOperator

log = logging.getLogger(__name__)

def load_cdm_settlement_report():
    # Подключаемся к нашему хранилищу
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    
    # Вся магия происходит в одном SQL-запросе!
    sql_query = """
        INSERT INTO cdm.dm_settlement_report (
            restaurant_id,
            restaurant_name,
            settlement_date,
            orders_count,
            orders_total_sum,
            orders_bonus_payment_sum,
            orders_bonus_granted_sum,
            order_processing_fee,
            restaurant_reward_sum
        )
        SELECT 
            r.restaurant_id,
            r.restaurant_name,
            t.date AS settlement_date,
            COUNT(DISTINCT f.order_id) AS orders_count,
            SUM(f.total_sum) AS orders_total_sum,
            SUM(f.bonus_payment) AS orders_bonus_payment_sum,
            SUM(f.bonus_grant) AS orders_bonus_granted_sum,
            SUM(f.total_sum) * 0.25 AS order_processing_fee,
            SUM(f.total_sum) - SUM(f.bonus_payment) - SUM(f.total_sum) * 0.25 AS restaurant_reward_sum
        FROM dds.fct_product_sales f
        JOIN dds.dm_orders o ON f.order_id = o.id
        JOIN dds.dm_restaurants r ON o.restaurant_id = r.id
        JOIN dds.dm_timestamps t ON o.timestamp_id = t.id
        WHERE o.order_status = 'CLOSED'
        GROUP BY 
            r.restaurant_id,
            r.restaurant_name,
            t.date
        ON CONFLICT (restaurant_id, settlement_date) DO UPDATE SET
            orders_count = EXCLUDED.orders_count,
            orders_total_sum = EXCLUDED.orders_total_sum,
            orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
            orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
            order_processing_fee = EXCLUDED.order_processing_fee,
            restaurant_reward_sum = EXCLUDED.restaurant_reward_sum;
    """
    
    with dwh_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql_query)
        # Применяем изменения
        conn.commit()
        log.info("Витрина cdm.dm_settlement_report успешно обновлена!")

# Описание DAG
with DAG(
    dag_id='cdm_settlement_report_load',
    schedule_interval='*/15 * * * *',
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5)
    }
) as dag:
    
    load_cdm_settlement_report_task = PythonOperator(
        task_id='load_cdm_settlement_report',
        python_callable=load_cdm_settlement_report
    )