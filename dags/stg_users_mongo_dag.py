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

# --- КЛАСС ДЛЯ ПОДКЛЮЧЕНИЯ К MONGO (из примера авторов) ---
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

# --- ФУНКЦИЯ ЗАГРУЗКИ ПОЛЬЗОВАТЕЛЕЙ ---
def load_users_from_mongo():
    # 1. Достаём настройки подключения из "сейфа" Airflow
    cert_path = Variable.get("MONGO_DB_CERTIFICATE_PATH")
    db_user = Variable.get("MONGO_DB_USER")
    db_pw = Variable.get("MONGO_DB_PASSWORD")
    rs = Variable.get("MONGO_DB_REPLICA_SET")
    db = Variable.get("MONGO_DB_DATABASE_NAME")
    host = Variable.get("MONGO_DB_HOST")

    # 2. Инициализируем подключения к обеим базам
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    mongo_connect = MongoConnect(cert_path, db_user, db_pw, host, rs, db, db)
    
    mongo_db = mongo_connect.client()
    collection = mongo_db.get_collection("users") # Обращаемся к коллекции users

    wf_key = 'mongo_users_workflow'

    with dwh_hook.get_conn() as pg_conn:
        with pg_conn.cursor() as cur:
            # 3. Достаём наш курсор (последнюю дату загрузки)
            cur.execute(
                "SELECT workflow_settings FROM stg.srv_wf_settings WHERE workflow_key = %s;",
                (wf_key,)
            )
            res = cur.fetchone()

            # По умолчанию ставим 1970 год, чтобы при первом запуске выгрузилось всё
            last_loaded_ts = datetime(1970, 1, 1)
            if res:
                settings = res[0]
                if isinstance(settings, str):
                    settings = json.loads(settings)
                last_loaded_ts_str = settings.get('last_loaded_ts')
                if last_loaded_ts_str:
                    last_loaded_ts = datetime.fromisoformat(last_loaded_ts_str)

        log.info(f"Ищем пользователей с update_ts больше {last_loaded_ts}")

        # 4. Фильтруем и выгружаем данные из MongoDB (по 1000 строк за раз)
        filter_query = {'update_ts': {'$gt': last_loaded_ts}}
        sort_order = [('update_ts', 1)]
        docs = list(collection.find(filter=filter_query, sort=sort_order, limit=1000))

        if not docs:
            log.info("Новых пользователей не найдено.")
            return

        log.info(f"Найдено {len(docs)} новых пользователей. Начинаем перенос...")

        # 5. Преобразуем данные
        records_to_insert = []
        for doc in docs:
            object_id = str(doc['_id'])
            update_ts = doc['update_ts']
            
            # Конвертируем документ в JSON. 
            # default=str нужен, чтобы даты и ObjectId не вызывали ошибку конвертации
            object_value = json.dumps(doc, default=str) 
            
            records_to_insert.append((object_id, object_value, update_ts))

        # 6. Сохраняем в DWH и обновляем курсор в одной транзакции
        with pg_conn.cursor() as cur:
            insert_query = """
                INSERT INTO stg.ordersystem_users (object_id, object_value, update_ts)
                VALUES (%s, %s, %s)
                ON CONFLICT (object_id) DO UPDATE SET
                    object_value = EXCLUDED.object_value,
                    update_ts = EXCLUDED.update_ts;
            """
            cur.executemany(insert_query, records_to_insert)

            # Находим максимальную дату из этой пачки данных
            max_ts = max([doc['update_ts'] for doc in docs])

            # Сохраняем новый курсор в ISO-формате (чтобы JSON его "съел")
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

        # Применяем изменения
        pg_conn.commit()
        log.info(f"Успешно загружено {len(docs)} записей. Новый курсор: {max_ts}")

# --- ОПИСАНИЕ DAG ---
with DAG(
    dag_id='stg_mongo_users_load',
    schedule_interval='*/15 * * * *',
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    }
) as dag:

    load_users_task = PythonOperator(
        task_id='load_users',
        python_callable=load_users_from_mongo
    )