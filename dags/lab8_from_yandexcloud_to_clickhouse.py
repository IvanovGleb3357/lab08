from airflow.decorators import dag, task
from airflow.models import Variable
import xmltodict
import requests
import re
import os
import clickhouse_connect
import pandas as pd
import json
from datetime import datetime
import zipfile
import shutil
from datetime import datetime, timezone, timedelta
import pytz
from airflow.utils.log.logging_mixin import LoggingMixin


def get_p1day(key_string):
    pattern = r'year=(\d{4})/month=(\d{2})/day=(\d{2})'
    try:
        match = re.search(pattern, key_string)
        year = match.group(1)
        month = match.group(2)
        day = match.group(3)
        return year+month+day
    except:
        return '19000101'
    
def get_source_cd(key_string):
    source = os.path.basename(key_string).split('.', 1)[0]
    valid_sources = {'device_events', 'location_events', 'browser_events', 'geo_events'}
    if source not in valid_sources:
        raise ValueError(f"Invalid source: '{source}'. Valid sources are: {list(valid_sources)}")
    return source

def get_clickhouse_client():
    """Создает и возвращает клиент ClickHouse"""
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USERNAME,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE
        )
        return client
    except Exception as e:
        log.info(f"Ошибка при подключении к ClickHouse: {e}")
        raise
        
def process_and_load_events(df_json, event_type, create_table_query, target_table_name, processed_keys_table_name):
    """Общая функция для обработки событий и загрузки в ClickHouse"""
    
    processing_start_ts = str(datetime.now(moscow_tz))
    
    client = None
    try:
        # Подключаемся к ClickHouse
        client = get_clickhouse_client()
        
        # Создаем таблицу
        client.command(create_table_query)
        log.info(f"Таблица {target_table_name} создана/проверена")

        # Обрабатываем данные
        df = pd.read_json(df_json)
        filtered_df = df.query(f"SourceCd == '{event_type}'")
        log.info(f"Найдено {len(filtered_df)} {event_type} файлов")
        
        if len(filtered_df) == 0:
            log.info(f"Предупреждение: нет данных для {event_type}")
            return f"{event_type}: 0 записей"
        
        event_data = []
        temp_dir = f'/tmp/zip_files_{event_type}_{datetime.now().strftime("%Y%m%d_%H%M%S")}'
        os.makedirs(temp_dir, exist_ok=True)
        
        try:
            for i, row in filtered_df.iterrows():
                try:
                    zip_url = YANDEX_STORAGE_URL + row['Key']
                    response = requests.get(zip_url)
                    response.raise_for_status()
                    zip_file_path = os.path.join(temp_dir, os.path.basename(zip_url))
                    
                    with open(zip_file_path, 'wb') as f:
                        f.write(response.content)
                    with zipfile.ZipFile(zip_file_path, 'r') as zip_ref:
                        zip_ref.extractall(temp_dir)
                    
                    log.info(f"{event_type} файл {zip_file_path} успешно загружен и распакован. {row['Key']}")
                    
                    json_files = [f for f in os.listdir(temp_dir) if f.endswith('.jsonl')]
                    
                    for json_file in json_files:
                        file_path = os.path.join(temp_dir, json_file)
                        with open(file_path, 'r') as f:
                            for line in f:
                                event_info = json.loads(line)
                                event_data.append({
                                    'Key': row['Key'],
                                    'P1day': row['P1day'],
                                    'Event_Name': json_file,
                                    **event_info
                                })
                    
                except Exception as e:
                    log.info(f"Ошибка при обработке {event_type}: {e}")
            
            # Создаем DataFrame и загружаем в ClickHouse
            if event_data:
                events_df = pd.DataFrame(event_data)
                events_df = events_df.astype(str)  # Конвертируем все в строки для ClickHouse
                
                processed_keys_df = events_df[['Key']].drop_duplicates()
                processed_keys_df['Processing_start_ts'] = processing_start_ts
                processed_keys_df['Processing_end_ts'] = str(datetime.now(moscow_tz))
                
                log.info(f"Загружаем {len(processed_keys_df)} записей в {processed_keys_table_name}")
                client.insert_df(
                    table=processed_keys_table_name,
                    df=processed_keys_df,
                    database=CLICKHOUSE_DATABASE
                )
                log.info(f"Успешно загружено {len(processed_keys_df)} записей в {processed_keys_table_name}")

                
                log.info(f"Загружаем {len(events_df)} записей в {target_table_name}")
                client.insert_df(
                    table=target_table_name,
                    df=events_df,
                    database=CLICKHOUSE_DATABASE
                )
                result = f"{event_type}: {len(events_df)} записей"
                log.info(f"Успешно загружено {len(events_df)} записей в {target_table_name}")



            else:
                result = f"{event_type}: 0 записей"
                log.info(f"Нет данных для загрузки в {target_table_name}")
            
            return result
            
        finally:
            # Очищаем временную папку
            if os.path.exists(temp_dir):
                shutil.rmtree(temp_dir)
        
    except Exception as e:
        log.info(f"Ошибка при обработке {event_type}: {e}")
        return f"{event_type}: ошибка - {str(e)}"
    finally:
        # Закрываем соединение с ClickHouse
        if client:
            client.close()

def get_config():
    """Получает конфигурацию из Airflow Variables"""
    return {
        'CLICKHOUSE_DATABASE': Variable.get("CLICKHOUSE_DATABASE"),
        'CLICKHOUSE_PASSWORD': Variable.get("CLICKHOUSE_PASSWORD"),
        'CLICKHOUSE_USERNAME': Variable.get("CLICKHOUSE_USERNAME"),
        'CLICKHOUSE_PORT': int(Variable.get("CLICKHOUSE_PORT")),
        'CLICKHOUSE_HOST': Variable.get("CLICKHOUSE_HOST"),
        'YANDEX_STORAGE_URL': Variable.get("YANDEX_STORAGE_URL"),
        'CLICKHOUSE_TABLE': Variable.get("CLICKHOUSE_RAW_DATA_TABLE"),
        'START_DT': Variable.get("START_DT"),
        'END_DT': Variable.get("END_DT"),
        'USE_ARBITRARY_PERIOD': Variable.get("USE_ARBITRARY_PERIOD"),
        'QUERY_LAG': Variable.get("QUERY_LAG"),
        'QUERY_DEPTH': Variable.get("QUERY_DEPTH"),
        'PROCESSED_KEYS_TABLE': Variable.get("PROCESSED_KEYS_TABLE"),
        'LOCATION_EVENTS_TABLE': Variable.get("LOCATION_EVENTS_TABLE"),
        'GEO_EVENTS_TABLE': Variable.get("GEO_EVENTS_TABLE"),
        'BROWSER_EVENTS_TABLE': Variable.get("BROWSER_EVENTS_TABLE"),
        'DEVICE_EVENTS_TABLE': Variable.get("DEVICE_EVENTS_TABLE")
    }

config = get_config()

log = LoggingMixin().log

moscow_tz = pytz.timezone('Europe/Moscow')
today_moscow_date = datetime.now(moscow_tz).date()

CLICKHOUSE_HOST     = config['CLICKHOUSE_HOST']
CLICKHOUSE_PORT     = config['CLICKHOUSE_PORT']
CLICKHOUSE_USERNAME = config['CLICKHOUSE_USERNAME']
CLICKHOUSE_PASSWORD = config['CLICKHOUSE_PASSWORD']
CLICKHOUSE_DATABASE = config['CLICKHOUSE_DATABASE']
YANDEX_STORAGE_URL  = config['YANDEX_STORAGE_URL']
USE_ARBITRARY_PERIOD = config['USE_ARBITRARY_PERIOD']
QUERY_DEPTH          = config['QUERY_DEPTH']
QUERY_LAG            = config['QUERY_LAG']
PROCESSED_KEYS_TABLE = config['PROCESSED_KEYS_TABLE']
LOCATION_EVENTS_TABLE = config['LOCATION_EVENTS_TABLE']
GEO_EVENTS_TABLE = config['GEO_EVENTS_TABLE']
BROWSER_EVENTS_TABLE = config['BROWSER_EVENTS_TABLE']
DEVICE_EVENTS_TABLE = config['DEVICE_EVENTS_TABLE']

if USE_ARBITRARY_PERIOD.lower() == "true":
    START_DT = config['START_DT']
    END_DT = config['END_DT']
else:
    START_DT = str(today_moscow_date - timedelta(days=int(QUERY_LAG) + int(QUERY_DEPTH) - 1))
    END_DT = str(today_moscow_date - timedelta(days=int(QUERY_LAG) - 1))



# SQL запросы для создания таблиц

create_browser_table_query = f'''
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DATABASE}.{BROWSER_EVENTS_TABLE}
    (
        Key String,
        Event_Name String,
        click_id String,
        event_id String,
        event_timestamp String,
        event_type String,
        browser_name String,
        browser_language String,
        browser_user_agent String,
        SourceCd String,
        P1day String
    )
    ENGINE = MergeTree()
    PARTITION BY (P1day, SourceCd)
    PRIMARY KEY Key
    ORDER BY Key
    SETTINGS index_granularity = 8192
'''
create_device_table_query = f'''
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DATABASE}.{DEVICE_EVENTS_TABLE}
    (
        Key String,
        Event_Name String,
        click_id String,
        device_type String,
        device_is_mobile String,
        user_custom_id String,
        user_domain_id String,
        os String,
        os_name String,
        os_timezone String,
        SourceCd String,
        P1day String
    )
    ENGINE = MergeTree()
    PARTITION BY (P1day, SourceCd)
    PRIMARY KEY Key
    ORDER BY Key
    SETTINGS index_granularity = 8192
'''
create_geo_table_query = f'''
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DATABASE}.{GEO_EVENTS_TABLE}
    (
        Key String,
        Event_Name String,
        click_id String,
        geo_country String,
        geo_timezone String,
        geo_region_name String,
        ip_address String,
        geo_latitude String,
        geo_longitude String,
        SourceCd String,
        P1day String
    )
    ENGINE = MergeTree()
    PARTITION BY (P1day, SourceCd)
    PRIMARY KEY Key
    ORDER BY Key
    SETTINGS index_granularity = 8192
'''
create_location_table_query = f'''
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DATABASE}.{LOCATION_EVENTS_TABLE}
    (
        Key String,
        Event_Name String,
        event_id String,
        page_url String,
        page_url_path String,
        referer_url String,
        referer_medium String,
        utm_medium String,
        utm_source String,
        utm_content String,
        utm_campaign String,
        SourceCd String,
        P1day String
    )
    ENGINE = MergeTree()
    PARTITION BY (P1day, SourceCd)
    PRIMARY KEY Key
    ORDER BY Key
    SETTINGS index_granularity = 8192
'''
create_processed_keys_table_query = f'''
    CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DATABASE}.{PROCESSED_KEYS_TABLE}
    (
        Key String,
        Processing_start_ts String,
        Processing_end_ts String
    )
    ENGINE = MergeTree()
    PRIMARY KEY Key
    ORDER BY Key
    SETTINGS index_granularity = 8192
'''


@dag(
    dag_id='lab08_data_pipeline',
    start_date=datetime(2023, 1, 1),
    schedule=timedelta(hours=1),
    catchup=False,
    tags=['lab8', 'yandex_cloud', 'clickhouse'],
)
def lab08():
    
    @task
    def get_xml_and_prepare_df(url):

        log.info(f"START_DT: {START_DT}")
        log.info(f"END_DT: {END_DT}")
        log.info(f"URL: {url}")
        
        all_contents = []
        continuation_token = None
        
        try:
            while True:
                params = {'list-type': '2'}
                if continuation_token:
                    params['continuation-token'] = continuation_token
                
                response = requests.get(url, params=params)
                response.raise_for_status()
                xml_content = response.text
                log.info(f"XML-страница получена")
                
                parsed_dict = xmltodict.parse(xml_content)
                contents = parsed_dict['ListBucketResult']['Contents']
                all_contents.extend(contents)
                
                # Проверяем есть ли continuation token для следующей страницы
                continuation_token = parsed_dict['ListBucketResult'].get('NextContinuationToken')
                log.info(f'continuation_token = {continuation_token}')
                if not continuation_token:
                    break
                    
            log.info(f"Всего получено объектов: {len(all_contents)}")
                
        except requests.exceptions.RequestException as e:
            log.error(f"Ошибка при выполнении HTTP-запроса: {e}")
            raise
        except Exception as e:
            log.error(f"Произошла непредвиденная ошибка: {e}")
            raise
            
        df = pd.DataFrame(all_contents)
        df['SourceCd'] = df['Key'].apply(get_source_cd)
        df['P1day'] = df['Key'].apply(get_p1day)
        df = df.query(f"P1day >= '{START_DT.replace('-', '')}' and P1day < '{END_DT.replace('-', '')}'")
        log.info(f"После фильтрации осталось: {len(df)} строк")
        
        return df.to_json(date_format='iso')
        
    @task
    def duplicates_protections(df_json, create_processed_keys_query, processed_keys_table_name):
        """Защита от дубликатов/повторных запусков"""
        recieved_keys_df = pd.read_json(df_json)
        log.info("=" * 50)
        log.info(f"Получено {len(recieved_keys_df)} ключей")
        log.info("=" * 50)
        
        client = get_clickhouse_client()
        
        client.command(create_processed_keys_query)
        log.info(f"Таблица {processed_keys_table_name} создана/проверена")
        
        processed_keys_df = client.query_df(f'select Key from gleb_ivanov.{processed_keys_table_name}')
        if len(processed_keys_df) != 0:
            unprocessed_keys_df = recieved_keys_df.merge(
                    processed_keys_df['Key'], 
                    on='Key', 
                    how='left', 
                    indicator=True
                ).query('_merge == "left_only"').drop('_merge', axis=1)
        else:
            unprocessed_keys_df = recieved_keys_df
        
        log.info("=" * 50)
        log.info(f"Из них {len(unprocessed_keys_df)} необработанных ключей")
        log.info("=" * 50)
        return unprocessed_keys_df.to_json(date_format='iso')

    @task
    def process_location_events(df_json):
        """Обработка location_events и запись в ClickHouse"""
        return process_and_load_events(df_json, 'location_events', create_location_table_query, LOCATION_EVENTS_TABLE, PROCESSED_KEYS_TABLE)
    
    @task
    def process_geo_events(df_json):
        """Обработка geo_events и запись в ClickHouse"""
        return process_and_load_events(df_json, 'geo_events', create_geo_table_query, GEO_EVENTS_TABLE, PROCESSED_KEYS_TABLE)
    
    @task
    def process_browser_events(df_json):
        """Обработка browser_events и запись в ClickHouse"""
        return process_and_load_events(df_json, 'browser_events', create_browser_table_query, BROWSER_EVENTS_TABLE, PROCESSED_KEYS_TABLE)
    
    @task
    def process_device_events(df_json):
        """Обработка device_events и запись в ClickHouse"""
        return process_and_load_events(df_json, 'device_events', create_device_table_query, DEVICE_EVENTS_TABLE, PROCESSED_KEYS_TABLE)
    


    @task
    def finalize_processing(location_result, geo_result, browser_result, device_result):
        """Финальная задача для логирования результатов"""
        log.info("=" * 50)
        log.info("ОБРАБОТКА ЗАВЕРШЕНА")
        log.info("=" * 50)
        log.info(f"Location events: {location_result}")
        log.info(f"Geo events: {geo_result}")
        log.info(f"Browser events: {browser_result}")
        log.info(f"Device events: {device_result}")
        log.info(f"Все данные c {START_DT} по {END_DT} успешно загружены в ClickHouse")
        return "Готово"

    # Workflow - последовательное выполнение с загрузкой данных в каждой задаче
    prepared_df = get_xml_and_prepare_df(YANDEX_STORAGE_URL)
    unprocessed_keys_df = duplicates_protections(prepared_df, create_processed_keys_table_query, PROCESSED_KEYS_TABLE)
    prepared_df >> unprocessed_keys_df
    
    # Последовательное выполнение задач
    location_result = process_location_events(unprocessed_keys_df)
    geo_result = process_geo_events(unprocessed_keys_df)
    browser_result = process_browser_events(unprocessed_keys_df)
    device_result = process_device_events(unprocessed_keys_df)
    
    # Устанавливаем зависимости для последовательного выполнения
    location_result >> geo_result >> browser_result >> device_result
    
    # Финальная задача для логирования
    finalize_processing(location_result, geo_result, browser_result, device_result)

actual_dag = lab08()