import json
import logging
import requests
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python_operator import PythonOperator

log = logging.getLogger(__name__)

# --- КОНСТАНТЫ И НАСТРОЙКИ API ---
API_KEY = '25c27781-8fde-4b30-a22e-524044a7580f'
NICKNAME = 'babakov-artem-ya' 
COHORT = '15'
BASE_URL = 'https://d5d04q7d963eapoepsqr.apigw.yandexcloud.net'

HEADERS = {
    'X-Nickname': NICKNAME,
    'X-Cohort': COHORT,
    'X-API-KEY': API_KEY
}

# --- ФУНКЦИЯ 1: ЗАГРУЗКА КУРЬЕРОВ ---
def load_couriers_from_api():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    offset = 0
    limit = 50
    records_inserted = 0

    while True:
        url = f"{BASE_URL}/couriers?sort_field=_id&sort_direction=asc&limit={limit}&offset={offset}"
        response = requests.get(url, headers=HEADERS)
        response.raise_for_status() # Проверка, что нет ошибки 4xx или 5xx
        docs = response.json()
        
        if not docs: # Если пришёл пустой список — значит данные закончились
            break
            
        records_to_insert = []
        for doc in docs:
            object_id = str(doc['_id'])
            object_value = json.dumps(doc, ensure_ascii=False)
            update_ts = datetime.now() # Техническое поле времени загрузки в STG
            records_to_insert.append((object_id, object_value, update_ts))
            
        with dwh_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO stg.deliverysystem_couriers (object_id, object_value, update_ts)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (object_id) DO UPDATE SET
                        object_value = EXCLUDED.object_value,
                        update_ts = EXCLUDED.update_ts;
                """, records_to_insert)
            conn.commit()
            
        records_inserted += len(docs)
        offset += limit # Сдвигаем окно пагинации
        log.info(f"Курьеры: загружена пачка, offset теперь {offset}")
        
    log.info(f"Всего загружено/обновлено {records_inserted} курьеров.")

# --- ФУНКЦИЯ 2: ЗАГРУЗКА ДОСТАВОК ---
def load_deliveries_from_api():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    
    # Динамическое окно за 7 дней (до текущего момента)
    end_date = datetime.now()
    start_date = end_date - timedelta(days=7)
    
    from_str = start_date.strftime('%Y-%m-%d %H:%M:%S')
    to_str = end_date.strftime('%Y-%m-%d %H:%M:%S')
    
    offset = 0
    limit = 50
    records_inserted = 0
    
    while True:
        # Для доставок сортируем по дате создания
        url = f"{BASE_URL}/deliveries?from={from_str}&to={to_str}&sort_field=date&sort_direction=asc&limit={limit}&offset={offset}"
        response = requests.get(url, headers=HEADERS)
        response.raise_for_status()
        docs = response.json()
        
        if not docs:
            break
            
        records_to_insert = []
        for doc in docs:
            # У доставок ID лежит в поле delivery_id
            object_id = str(doc['delivery_id'])
            object_value = json.dumps(doc, ensure_ascii=False)
            update_ts = datetime.now()
            records_to_insert.append((object_id, object_value, update_ts))
            
        with dwh_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO stg.deliverysystem_deliveries (object_id, object_value, update_ts)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (object_id) DO UPDATE SET
                        object_value = EXCLUDED.object_value,
                        update_ts = EXCLUDED.update_ts;
                """, records_to_insert)
            conn.commit()
            
        records_inserted += len(docs)
        offset += limit
        log.info(f"Доставки: загружена пачка, offset теперь {offset}")
        
    log.info(f"Всего загружено {records_inserted} доставок с {from_str} по {to_str}.")

# --- ОПИСАНИЕ DAG ---
with DAG(
    dag_id='stg_delivery_system_api_load',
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
        task_id='load_couriers_from_api',
        python_callable=load_couriers_from_api
    )

    load_deliveries_task = PythonOperator(
        task_id='load_deliveries_from_api',
        python_callable=load_deliveries_from_api
    )

    # Курьеры и доставки загружаются параллельно
    [load_couriers_task, load_deliveries_task]