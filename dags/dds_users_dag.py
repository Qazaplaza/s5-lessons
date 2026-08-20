import json
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python_operator import PythonOperator
from lib.dict_util import str2json

log = logging.getLogger(__name__)

def load_dm_users():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    wf_key = 'users_stg_to_dds_workflow'
    
    with dwh_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s;",
                (wf_key,)
            )
            res = cur.fetchone()
            
            last_loaded_id = -1
            if res:
                settings = res[0]
                if isinstance(settings, str):
                    settings = json.loads(settings)
                last_loaded_id = settings.get('last_loaded_id', -1)
                
        log.info(f"Читаем данные из stg.ordersystem_users, где id > {last_loaded_id}")
        
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, object_value 
                FROM stg.ordersystem_users 
                WHERE id > %s 
                ORDER BY id ASC;
                """,
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых пользователей для загрузки не найдено.")
            return
            
        users_to_insert = []
        for row in records:
            
            obj = str2json(row[1]) 
            
            user_id = str(obj.get('_id'))
            user_name = obj.get('name')
            user_login = obj.get('login')
            
            users_to_insert.append((user_id, user_name, user_login))
            
        with conn.cursor() as cur:
            insert_query = """
                INSERT INTO dds.dm_users (user_id, user_name, user_login)
                VALUES (%s, %s, %s)
                ON CONFLICT (user_id) DO UPDATE SET
                    user_name = EXCLUDED.user_name,
                    user_login = EXCLUDED.user_login;
            """
            cur.executemany(insert_query, users_to_insert)
            
            max_id = max([r[0] for r in records])
            new_settings = json.dumps({"last_loaded_id": max_id})
            
            cur.execute(
                """
                INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                VALUES (%s, %s)
                ON CONFLICT (workflow_key) DO UPDATE 
                SET workflow_settings = EXCLUDED.workflow_settings;
                """,
                (wf_key, new_settings)
            )
            
        conn.commit()
        log.info(f"Успешно загружено {len(records)} пользователей в DDS. Новый курсор: {max_id}")

def load_dm_restaurants():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    wf_key = 'restaurants_stg_to_dds_workflow'
    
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
            # Забираем id, JSON и дату обновления из STG
            cur.execute(
                "SELECT id, object_value, update_ts FROM stg.ordersystem_restaurants WHERE id > %s ORDER BY id ASC;",
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых ресторанов нет.")
            return
            
        restaurants_to_insert = []
        for row in records:
            obj = str2json(row[1]) 
            update_ts = row[2] 
            
            restaurant_id = str(obj.get('_id'))
            restaurant_name = obj.get('name')
            active_from = update_ts
            active_to = datetime(2099, 12, 31) # "Бесконечность"
            
            restaurants_to_insert.append((restaurant_id, restaurant_name, active_from, active_to))
            
        with conn.cursor() as cur:
            insert_query = """
                INSERT INTO dds.dm_restaurants (restaurant_id, restaurant_name, active_from, active_to)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (restaurant_id) DO UPDATE SET
                    restaurant_name = EXCLUDED.restaurant_name,
                    active_from = EXCLUDED.active_from,
                    active_to = EXCLUDED.active_to;
            """
            cur.executemany(insert_query, restaurants_to_insert)
            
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
        log.info(f"Успешно загружено {len(records)} ресторанов.")

def load_dm_timestamps():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    # Свой уникальный ключ курсора для таблицы времени
    wf_key = 'timestamps_stg_to_dds_workflow'
    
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
            # Читаем данные из таблицы ЗАКАЗОВ
            cur.execute(
                "SELECT id, object_value FROM stg.ordersystem_orders WHERE id > %s ORDER BY id ASC;",
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых заказов для извлечения дат не найдено.")
            return
            
        timestamps_to_insert = []
        for row in records:
            obj = str2json(row[1]) 
            final_status = obj.get('final_status')
            
            # Нас интересуют только завершенные или отмененные заказы
            if final_status in ['CLOSED', 'CANCELLED']:
                ts_str = obj.get('date') # Пример: "2022-10-23 18:10:18.000"
                
                # Парсим строку в полноценный объект datetime (с миллисекундами или без)
                try:
                    dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S.%f")

                dt = dt.replace(microsecond=0)
                
                # Извлекаем все нужные кусочки даты
                ts = dt
                year = dt.year
                month = dt.month
                day = dt.day
                date_val = dt.date()
                time_val = dt.time()
                
                timestamps_to_insert.append((ts, year, month, day, date_val, time_val))
                
        with conn.cursor() as cur:
            # Вставляем данные только если список не пуст
            if timestamps_to_insert:
                insert_query = """
                    INSERT INTO dds.dm_timestamps (ts, year, month, day, date, time)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (ts) DO NOTHING;
                """
                cur.executemany(insert_query, timestamps_to_insert)
            
            # Курсор обновляем в любом случае по ВСЕМ просмотренным строкам (даже если статус был IN_PROGRESS)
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
        log.info(f"Успешно обработано {len(records)} заказов. Извлечены даты.")

def load_dm_products():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    # Свой уникальный ключ для курсора продуктов
    wf_key = 'products_stg_to_dds_workflow'
    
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
            # Читаем данные из РЕСТОРАНОВ (именно там лежит меню)
            cur.execute(
                "SELECT id, object_value, update_ts FROM stg.ordersystem_restaurants WHERE id > %s ORDER BY id ASC;",
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых ресторанов для извлечения меню не найдено.")
            return
            
        # --- ВАЖНО: Получаем шпаргалку с ID ресторанов ---
        # Выгружаем соответствие: restaurant_id (строка из Монго) -> id (суррогатный ключ из DDS)
        with conn.cursor() as cur:
            cur.execute("SELECT id, restaurant_id FROM dds.dm_restaurants;")
            # Создаем словарь: {'626a81...': 1, '626a82...': 2}
            restaurant_map = {row[1]: row[0] for row in cur.fetchall()}

        products_to_insert = []
        for row in records:
            obj = str2json(row[1]) 
            update_ts = row[2]
            
            rest_id_str = str(obj.get('_id'))
            # Ищем суррогатный числовой ID ресторана в нашей шпаргалке
            surrogate_rest_id = restaurant_map.get(rest_id_str)
            
            if not surrogate_rest_id:
                log.warning(f"Ресторан {rest_id_str} не найден в dds.dm_restaurants. Пропускаем.")
                continue
                
            # Достаем список продуктов из поля menu
            menu = obj.get('menu', [])
            for item in menu:
                prod_id = str(item.get('_id'))
                prod_name = item.get('name')
                prod_price = item.get('price')
                
                active_from = update_ts
                active_to = datetime(2099, 12, 31)
                
                products_to_insert.append((
                    surrogate_rest_id, 
                    prod_id, 
                    prod_name, 
                    prod_price, 
                    active_from, 
                    active_to
                ))
                
        with conn.cursor() as cur:
            if products_to_insert:
                insert_query = """
                    INSERT INTO dds.dm_products (restaurant_id, product_id, product_name, product_price, active_from, active_to)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (product_id) DO UPDATE SET
                        restaurant_id = EXCLUDED.restaurant_id,
                        product_name = EXCLUDED.product_name,
                        product_price = EXCLUDED.product_price,
                        active_from = EXCLUDED.active_from,
                        active_to = EXCLUDED.active_to;
                """
                cur.executemany(insert_query, products_to_insert)
            
            # Обновляем курсор на основе обработанных строк из stg.ordersystem_restaurants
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
        log.info(f"Успешно обработано {len(records)} ресторанов. Добавлено/обновлено {len(products_to_insert)} продуктов.")

def load_dm_orders():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    wf_key = 'orders_stg_to_dds_workflow'
    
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
            # Читаем заказы из STG
            cur.execute(
                "SELECT id, object_value FROM stg.ordersystem_orders WHERE id > %s ORDER BY id ASC;",
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых заказов не найдено.")
            return
            
        # --- Выгружаем три шпаргалки для внешних ключей (FK) ---
        with conn.cursor() as cur:
            # Шпаргалка пользователей
            cur.execute("SELECT user_id, id FROM dds.dm_users;")
            user_map = {row[0]: row[1] for row in cur.fetchall()}
            
            # Шпаргалка ресторанов
            cur.execute("SELECT restaurant_id, id FROM dds.dm_restaurants;")
            restaurant_map = {row[0]: row[1] for row in cur.fetchall()}
            
            # Шпаргалка времени
            cur.execute("SELECT ts, id FROM dds.dm_timestamps;")
            timestamp_map = {row[0]: row[1] for row in cur.fetchall()}

        orders_to_insert = []
        for row in records:
            obj = str2json(row[1]) 
            final_status = obj.get('final_status')
            
            # Пропускаем заказы в статусе IN_PROGRESS и т.д.
            if final_status not in ['CLOSED', 'CANCELLED']:
                continue
                
            order_key = str(obj.get('_id'))
            
            # В JSON заказов юзер и ресторан лежат как вложенные словари
            user_id_str = str(obj.get('user', {}).get('id'))
            rest_id_str = str(obj.get('restaurant', {}).get('id'))
            
            # Парсим и обрезаем время до секунд (как делали в dm_timestamps)
            ts_str = obj.get('date')
            try:
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S.%f")
            dt = dt.replace(microsecond=0)
            
            # Ищем числовые FK в наших словарях
            user_fk = user_map.get(user_id_str)
            rest_fk = restaurant_map.get(rest_id_str)
            ts_fk = timestamp_map.get(dt)
            
            # Если хотя бы один ключ не найден — пропускаем строку (защита от ошибок целостности)
            if not user_fk or not rest_fk or not ts_fk:
                log.warning(f"FK не найдены для заказа {order_key}. user:{user_fk}, rest:{rest_fk}, ts:{ts_fk}")
                continue
                
            orders_to_insert.append((user_fk, rest_fk, ts_fk, order_key, final_status))
                
        with conn.cursor() as cur:
            if orders_to_insert:
                insert_query = """
                    INSERT INTO dds.dm_orders (user_id, restaurant_id, timestamp_id, order_key, order_status)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (order_key) DO UPDATE SET
                        order_status = EXCLUDED.order_status,
                        user_id = EXCLUDED.user_id,
                        restaurant_id = EXCLUDED.restaurant_id,
                        timestamp_id = EXCLUDED.timestamp_id;
                """
                cur.executemany(insert_query, orders_to_insert)
            
            # Обновляем курсор в любом случае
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
        log.info(f"Успешно загружено {len(orders_to_insert)} заказов в DDS.")

def load_fct_product_sales():
    dwh_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    # Свой уникальный ключ для курсора таблицы фактов
    wf_key = 'fct_product_sales_workflow'
    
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
            # Важно: читаем данные из БОНУСНОЙ СИСТЕМЫ (события bonus_transaction)
            cur.execute(
                """
                SELECT id, event_value 
                FROM stg.bonussystem_events 
                WHERE id > %s AND event_type = 'bonus_transaction'
                ORDER BY id ASC;
                """,
                (last_loaded_id,)
            )
            records = cur.fetchall()
            
        if not records:
            log.info("Новых бонусных транзакций для фактов продаж не найдено.")
            return
            
        # --- Выгружаем две шпаргалки для внешних ключей (FK) ---
        with conn.cursor() as cur:
            # Шпаргалка заказов
            cur.execute("SELECT order_key, id FROM dds.dm_orders;")
            order_map = {row[0]: row[1] for row in cur.fetchall()}
            
            # Шпаргалка продуктов
            cur.execute("SELECT product_id, id FROM dds.dm_products;")
            product_map = {row[0]: row[1] for row in cur.fetchall()}

        facts_to_insert = []
        for row in records:
            # row[1] содержит JSON с деталями транзакции
            event_value = str2json(row[1]) 
            
            order_key = str(event_value.get('order_id'))
            order_fk = order_map.get(order_key)
            
            if not order_fk:
                log.warning(f"Заказ {order_key} не найден в dds.dm_orders. Пропускаем.")
                continue
            
            # Список продуктов лежит в поле product_payments
            product_payments = event_value.get('product_payments', [])
            for prod in product_payments:
                prod_key = str(prod.get('product_id'))
                prod_fk = product_map.get(prod_key)
                
                if not prod_fk:
                    log.warning(f"Продукт {prod_key} не найден в dds.dm_products. Пропускаем.")
                    continue
                    
                # Достаем все нужные метрики
                count = prod.get('quantity')
                price = prod.get('price')
                total_sum = prod.get('product_cost')
                bonus_payment = prod.get('bonus_payment')
                bonus_grant = prod.get('bonus_grant')
                
                facts_to_insert.append((
                    prod_fk, order_fk, count, price, total_sum, bonus_payment, bonus_grant
                ))
                
        with conn.cursor() as cur:
            if facts_to_insert:
                insert_query = """
                    INSERT INTO dds.fct_product_sales (product_id, order_id, count, price, total_sum, bonus_payment, bonus_grant)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (order_id, product_id) DO UPDATE SET
                        count = EXCLUDED.count,
                        price = EXCLUDED.price,
                        total_sum = EXCLUDED.total_sum,
                        bonus_payment = EXCLUDED.bonus_payment,
                        bonus_grant = EXCLUDED.bonus_grant;
                """
                cur.executemany(insert_query, facts_to_insert)
            
            # Обновляем курсор на основе обработанных строк из stg.bonussystem_events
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
        log.info(f"Успешно загружено {len(facts_to_insert)} фактов продаж в DDS.")

with DAG(
    dag_id='dds_layer_load',
    schedule_interval='*/15 * * * *',
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    }
) as dag:

    load_dm_users_task = PythonOperator(
        task_id='load_dm_users',
        python_callable=load_dm_users
    )

    load_dm_restaurants_task = PythonOperator(
        task_id='load_dm_restaurants',
        python_callable=load_dm_restaurants
    )

    load_dm_timestamps_task = PythonOperator(
        task_id='load_dm_timestamps',
        python_callable=load_dm_timestamps
    )

    load_dm_products_task = PythonOperator(
        task_id='load_dm_products',
        python_callable=load_dm_products
    )

    load_dm_orders_task = PythonOperator(
        task_id='load_dm_orders',
        python_callable=load_dm_orders
    )

    load_fct_product_sales_task = PythonOperator(
        task_id='load_fct_product_sales',
        python_callable=load_fct_product_sales
    )

    load_dm_restaurants_task >> load_dm_products_task
    [load_dm_users_task, load_dm_restaurants_task, load_dm_timestamps_task] >> load_dm_orders_task
    [load_dm_orders_task, load_dm_products_task] >> load_fct_product_sales_task