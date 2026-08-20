import json
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python_operator import PythonOperator

# Настраиваем логирование, чтобы в UI Airflow было видно, что происходит
log = logging.getLogger(__name__)

def load_ranks():
    # 1. Инициализируем хуки для подключений
    source_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    dest_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')

    # 2. Вытаскиваем данные из источника
    log.info("Читаем данные из таблицы ranks на источнике...")
    records = source_hook.get_records("SELECT id, name, bonus_percent, min_payment_threshold FROM ranks;")
    log.info(f"Найдено строк: {len(records)}")

    # 3. Если данные есть, переливаем их в STG
    if records:
        log.info("Очищаем целевую таблицу stg.bonussystem_ranks...")
        dest_hook.run("TRUNCATE TABLE stg.bonussystem_ranks;")

        log.info("Вставляем свежие данные...")
        dest_hook.insert_rows(
            table="stg.bonussystem_ranks",
            rows=records,
            target_fields=['id', 'name', 'bonus_percent', 'min_payment_threshold'],
            commit_every=1000
        )
        log.info("Загрузка успешно завершена!")
    else:
        log.info("В источнике нет данных для загрузки.")

# --- ФУНКЦИЯ (Задание 3): ЗАГРУЗКИ ПОЛЬЗОВАТЕЛЕЙ ---
def load_users():
    source_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    dest_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    
    log.info("Читаем данные из users...")
    # В таблице users на источнике всего два нужных нам поля
    records = source_hook.get_records("SELECT id, order_user_id FROM users;")
    
    if records:
        log.info("Очищаем целевую таблицу stg.bonussystem_users...")
        dest_hook.run("TRUNCATE TABLE stg.bonussystem_users;")
        
        log.info("Вставляем свежие данные...")
        dest_hook.insert_rows(
            table="stg.bonussystem_users",
            rows=records,
            target_fields=['id', 'order_user_id'],
            commit_every=1000
        )
        log.info(f"Успешно загружено строк: {len(records)}")
    else:
        log.info("В источнике нет данных для загрузки.")

# --- ФУНКЦИЯ (Задание 4): ИНКРЕМЕНТАЛЬНАЯ ЗАГРУЗКА СОБЫТИЙ (ЗАГРУЗКИ OUTBOX) ---
def load_events():
    source_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    dest_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')

    wf_key = 'bonus_events_workflow'
    
    with dest_hook.get_conn() as dest_conn:
        with dest_conn.cursor() as cur:
            # 1. Считываем состояние (курсор) с предыдущего запуска
            cur.execute(
                "SELECT workflow_settings FROM stg.srv_wf_settings WHERE workflow_key = %s;", 
                (wf_key,)
            )
            res = cur.fetchone()
            
            last_loaded_id = -1
            if res:
                settings = res[0]
                # Если база вернула строку, парсим её. Если словарь — берем как есть
                if isinstance(settings, str):
                    settings = json.loads(settings)
                last_loaded_id = settings.get('last_loaded_id', -1)
            
        log.info(f"Начинаем загрузку событий с ID больше {last_loaded_id}")

        # 2. Вычитываем свежие записи из таблицы outbox на источнике
        with source_hook.get_conn() as source_conn:
            with source_conn.cursor() as source_cur:
                source_cur.execute(
                    """
                    SELECT id, event_ts, event_type, event_value 
                    FROM outbox 
                    WHERE id > %s 
                    ORDER BY id ASC;
                    """, 
                    (last_loaded_id,)
                )
                records = source_cur.fetchall()

        if not records:
            log.info("Новых событий в outbox не найдено.")
            return
            
        log.info(f"Найдено {len(records)} новых событий. Начинаем перенос...")
        
        # 3. Сохраняем данные и (4.) обновляем курсор в ОДНОЙ ТРАНЗАКЦИИ
        with dest_conn.cursor() as cur:
            # Вставляем данные в целевую таблицу
            insert_query = """
                INSERT INTO stg.bonussystem_events (id, event_ts, event_type, event_value)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    event_ts = EXCLUDED.event_ts,
                    event_type = EXCLUDED.event_type,
                    event_value = EXCLUDED.event_value;
            """
            cur.executemany(insert_query, records)
            
            # Вычисляем максимальный ID из только что вычитанных записей
            max_id = max([r[0] for r in records])
            
            # Обновляем (или создаем) курсор в таблице сервисных настроек
            new_settings = json.dumps({"last_loaded_id": max_id})
            cur.execute(
                """
                INSERT INTO stg.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%s, %s)
                ON CONFLICT (workflow_key) DO UPDATE 
                SET workflow_settings = EXCLUDED.workflow_settings;
                """,
                (wf_key, new_settings)
            )
        
        # Подтверждаем транзакцию — физически применяем изменения
        dest_conn.commit()
        log.info(f"Успешно загружено {len(records)} событий. Новый курсор: {max_id}")

# Описываем сам DAG
with DAG(
    dag_id='stg_bonussystem_ranks_load',
    schedule_interval='*/15 * * * *', # Запуск каждые 15 минут
    start_date=datetime(2026, 8, 1),  
    catchup=False,                    # Нам не нужно запускать даг за прошлые дни
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    }
) as dag:

    # Задача 1 (Задание №2)
    load_ranks_task = PythonOperator(
        task_id='load_ranks',
        python_callable=load_ranks
    )

    # Задача 2 (Задание №3)
    load_users_task = PythonOperator(
        task_id='load_users',
        python_callable=load_users
    )

    # Задача 3 (Задание №4)
    events_load_task = PythonOperator(
        task_id='events_load',
        python_callable=load_events
    )

    # Выстраиваем цепочку: ранги -> юзеры -> события
    load_ranks_task >> load_users_task >> events_load_task