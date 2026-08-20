import json
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python_operator import PythonOperator

log = logging.getLogger(__name__)

# --- Вспомогательная функция парсинга JSON ---
def str2json(str_val):
    return json.loads(str_val)

# --- ФУНКЦИЯ 1: ЗАГРУЗКА КУРЬЕРОВ ---
def load_dm_couriers():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    wf_key = 'couriers_stg_to_dds_workflow'
    
    with dwh_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s;", (wf_key,))
            res = cur.fetchone()
            last_loaded_id = -1
            if res:
                settings = res[0]
                if isinstance(settings, str):
                    settings = json.loads(settings)
                last_loaded_id = settings.get('last_loaded_id', -1)
                
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, object_value FROM stg.deliverysystem_couriers WHERE id > %s ORDER BY id ASC;",
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых курьеров в STG не найдено.")
            return
            
        couriers_to_insert = []
        for row in records:
            obj = str2json(row[1]) 
            courier_id = str(obj.get('_id'))
            courier_name = obj.get('name')
            couriers_to_insert.append((courier_id, courier_name))
            
        with conn.cursor() as cur:
            insert_query = """
                INSERT INTO dds.dm_couriers (courier_id, courier_name)
                VALUES (%s, %s)
                ON CONFLICT (courier_id) DO UPDATE SET
                    courier_name = EXCLUDED.courier_name;
            """
            cur.executemany(insert_query, couriers_to_insert)
            
            max_id = max([r[0] for r in records])
            new_settings = json.dumps({"last_loaded_id": max_id})
            cur.execute(
                """
                INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%s, %s)
                ON CONFLICT (workflow_key) DO UPDATE SET workflow_settings = EXCLUDED.workflow_settings;
                """,
                (wf_key, new_settings)
            )
        conn.commit()
        log.info(f"Успешно загружено {len(records)} курьеров в DDS.")

# --- ФУНКЦИЯ 2: ЗАГРУЗКА ДОСТАВОК ---
def load_dm_deliveries():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    wf_key = 'deliveries_stg_to_dds_workflow'
    
    with dwh_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s;", (wf_key,))
            res = cur.fetchone()
            last_loaded_id = -1
            if res:
                settings = res[0]
                if isinstance(settings, str):
                    settings = json.loads(settings)
                last_loaded_id = settings.get('last_loaded_id', -1)
                
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, object_value FROM stg.deliverysystem_deliveries WHERE id > %s ORDER BY id ASC;",
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых доставок в STG не найдено.")
            return
            
        with conn.cursor() as cur:
            # Шпаргалка заказов
            cur.execute("SELECT order_key, id FROM dds.dm_orders;")
            order_map = {row[0]: row[1] for row in cur.fetchall()}
            
            # Шпаргалка курьеров
            cur.execute("SELECT courier_id, id FROM dds.dm_couriers;")
            courier_map = {row[0]: row[1] for row in cur.fetchall()}

        deliveries_to_insert = []
        for row in records:
            obj = str2json(row[1]) 
            
            delivery_id = str(obj.get('delivery_id'))
            order_id_str = str(obj.get('order_id'))
            courier_id_str = str(obj.get('courier_id'))
            address = obj.get('address')
            rate = obj.get('rate')
            tip_sum = obj.get('tip_sum')
            
            # Парсим время
            ts_str = obj.get('delivery_ts')
            try:
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S.%f")
            
            order_fk = order_map.get(order_id_str)
            courier_fk = courier_map.get(courier_id_str)
            
            # В реальной жизни здесь мог бы быть механизм ожидания заказа, но мы просто пропускаем
            if not order_fk or not courier_fk:
                log.warning(f"FK не найдены для доставки {delivery_id}. Пропускаем.")
                continue
                
            deliveries_to_insert.append((delivery_id, order_fk, courier_fk, address, dt, rate, tip_sum))
                
        with conn.cursor() as cur:
            if deliveries_to_insert:
                insert_query = """
                    INSERT INTO dds.dm_deliveries (delivery_id, order_id, courier_id, address, delivery_ts, rate, tip_sum)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (delivery_id) DO UPDATE SET
                        order_id = EXCLUDED.order_id,
                        courier_id = EXCLUDED.courier_id,
                        address = EXCLUDED.address,
                        delivery_ts = EXCLUDED.delivery_ts,
                        rate = EXCLUDED.rate,
                        tip_sum = EXCLUDED.tip_sum;
                """
                cur.executemany(insert_query, deliveries_to_insert)
            
            max_id = max([r[0] for r in records])
            new_settings = json.dumps({"last_loaded_id": max_id})
            cur.execute(
                """
                INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%s, %s)
                ON CONFLICT (workflow_key) DO UPDATE SET workflow_settings = EXCLUDED.workflow_settings;
                """,
                (wf_key, new_settings)
            )
        conn.commit()
        log.info(f"Успешно загружено {len(deliveries_to_insert)} доставок в DDS.")

# --- ОПИСАНИЕ DAG ---
with DAG(
    dag_id='dds_delivery_system_load',
    schedule_interval='*/15 * * * *',
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    }
) as dag:

    load_couriers_task = PythonOperator(
        task_id='load_dm_couriers',
        python_callable=load_dm_couriers
    )

    load_deliveries_task = PythonOperator(
        task_id='load_dm_deliveries',
        python_callable=load_dm_deliveries
    )

    # Доставки грузятся ТОЛЬКО после курьеров
    load_couriers_task >> load_deliveries_task
