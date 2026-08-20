import json
import logging
from datetime import datetime, timedelta
from urllib.parse import quote_plus as quote
from pymongo.mongo_client import MongoClient

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python_operator import PythonOperator
from airflow.models.variable import Variable

log = logging.getLogger(__name__)

# --- КЛАСС ДЛЯ ПОДКЛЮЧЕНИЯ К MONGO ---
class MongoConnect:
    def __init__(self, cert_path, user, pw, host, rs, auth_db, main_db):
        self.user = user
        self.pw = pw
        self.hosts = [host]
        self.replica_set = rs
        self.auth_db = auth_db
        self.main_db = main_db
        self.cert_path = cert_path

    def url(self):
        return f"mongodb://{quote(self.user)}:{quote(self.pw)}@{','.join(self.hosts)}/?replicaSet={self.replica_set}&authSource={self.auth_db}"

    def client(self):
        return MongoClient(self.url(), tlsCAFile=self.cert_path)[self.main_db]

# --- ФУНКЦИЯ ЗАГРУЗКИ ЗАКАЗОВ ---
def load_orders_from_mongo():
    cert_path = Variable.get("MONGO_DB_CERTIFICATE_PATH")
    db_user = Variable.get("MONGO_DB_USER")
    db_pw = Variable.get("MONGO_DB_PASSWORD")
    rs = Variable.get("MONGO_DB_REPLICA_SET")
    db = Variable.get("MONGO_DB_DATABASE_NAME")
    host = Variable.get("MONGO_DB_HOST")

    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    mongo_connect = MongoConnect(cert_path, db_user, db_pw, host, rs, db, db)
    
    mongo_db = mongo_connect.client()
    # Меняем коллекцию на orders
    collection = mongo_db.get_collection("orders") 

    # Меняем ключ, чтобы не затереть прогресс загрузки пользователей
    wf_key = 'mongo_orders_workflow'

    with dwh_hook.get_conn() as pg_conn:
        with pg_conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM stg.srv_wf_settings WHERE workflow_key = %s;",
                (wf_key,)
            )
            res = cur.fetchone()

            last_loaded_ts = datetime(1970, 1, 1)
            if res:
                settings = res[0]
                if isinstance(settings, str):
                    settings = json.loads(settings)
                last_loaded_ts_str = settings.get('last_loaded_ts')
                if last_loaded_ts_str:
                    last_loaded_ts = datetime.fromisoformat(last_loaded_ts_str)

        log.info(f"Ищем заказы с update_ts больше {last_loaded_ts}")

        filter_query = {'update_ts': {'$gt': last_loaded_ts}}
        sort_order = [('update_ts', 1)]
        docs = list(collection.find(filter=filter_query, sort=sort_order, limit=50000))

        if not docs:
            log.info("Новых заказов не найдено.")
            return

        log.info(f"Найдено {len(docs)} новых заказов. Начинаем перенос...")

        records_to_insert = []
        for doc in docs:
            object_id = str(doc['_id'])
            update_ts = doc['update_ts']
            object_value = json.dumps(doc, default=str) 
            
            records_to_insert.append((object_id, object_value, update_ts))

        with pg_conn.cursor() as cur:
            # Меняем целевую таблицу на stg.ordersystem_orders
            insert_query = """
                INSERT INTO stg.ordersystem_orders (object_id, object_value, update_ts)
                VALUES (%s, %s, %s)
                ON CONFLICT (object_id) DO UPDATE SET
                    object_value = EXCLUDED.object_value,
                    update_ts = EXCLUDED.update_ts;
            """
            cur.executemany(insert_query, records_to_insert)

            max_ts = max([doc['update_ts'] for doc in docs])

            new_settings = json.dumps({"last_loaded_ts": max_ts.isoformat()})
            cur.execute(
                """
                INSERT INTO stg.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%s, %s)
                ON CONFLICT (workflow_key) DO UPDATE 
                SET workflow_settings = EXCLUDED.workflow_settings;
                """,
                (wf_key, new_settings)
            )

        pg_conn.commit()
        log.info(f"Успешно загружено {len(docs)} заказов. Новый курсор: {max_ts}")

# --- ОПИСАНИЕ DAG ---
with DAG(
    dag_id='stg_mongo_orders_load',
    schedule_interval='*/15 * * * *',
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    }
) as dag:

    load_orders_task = PythonOperator(
        task_id='load_orders',
        python_callable=load_orders_from_mongo
    )