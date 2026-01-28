from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.decorators import dag
import pendulum
import boto3
import os
import vertica_python
import logging
from airflow.models import Variable
import csv
import io

# Настройка логирования
logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)



# Конфигурация Vertica
VERTICA_CONFIG = {
    'host': Variable.get("VERTICA_HOST", default_var="vertica.data-engineer.education-services.ru"),
    'port': 5433,
    'user': Variable.get("VERTICA_USER", default_var="vt26011598b21d"),
    'password': "88d3ffa121c84c99be588b51943d7405",
    'database': Variable.get("VERTICA_DATABASE", default_var="dwh"),
    'schema': 'VT26011598B21D__STAGING',  # STG слой
    'session_label': 'airflow_etl',
    'read_timeout': 600,
    'unicode_error': 'replace'
}

def get_vertica_connection():
    """Создание подключения к Vertica"""
    try:
        conn = vertica_python.connect(**VERTICA_CONFIG)
        logger.info(f"Подключение к Vertica установлено. Схема: {VERTICA_CONFIG['schema']}")
        return conn
    except Exception as e:
        logger.error(f"Ошибка подключения к Vertica: {e}")
        raise


def s3_to_vertica_stg(bucket, key, table_name):
    """
    Единая функция: скачивает из S3 и загружает в Vertica
    """
    try:
        logger.info(f"Начинаю загрузку {key} из {bucket} в таблицу {table_name}")
        
        # 1. Создаем локальную директорию
        local_dir = "/data"                    #задание требует именно /data
        os.makedirs(local_dir, exist_ok=True)
        local_path = os.path.join(local_dir, key)
        # 2. Скачиваем из S3
        logger.info(f"Скачиваю файл {key}...")
    
        AWS_ACCESS_KEY_ID = "YANDEX_SECRET_KEY"
        AWS_SECRET_ACCESS_KEY = "YANDEX_SECRET_KEY"

        session = boto3.session.Session()
        s3_client = session.client(
        service_name='s3',
        endpoint_url='https://storage.yandexcloud.net',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )

        s3_client.download_file(bucket, key, local_path)
        
        
        # Загружаем в Vertica
        conn = get_vertica_connection()
        cursor = conn.cursor()
        
        full_table_name = f"{VERTICA_CONFIG['schema']}.{table_name}"
        
         # 4. Очищаем таблицу (TRUNCATE) перед загрузкой
        logger.info(f"Очищаю таблицу {full_table_name}...")
        cursor.execute(f"TRUNCATE TABLE {full_table_name}")
        logger.info(f"Таблица очищена")
        
        # Просто загружаем без TRUNCATE
        copy_query = f"""
        COPY {full_table_name} 
        FROM LOCAL '{local_path}'
        DELIMITER ','
        ENCLOSED BY '"'
        SKIP 1
        DIRECT;
        """
        
        cursor.execute(copy_query)
        conn.commit()
        
        rows = cursor.rowcount
        logger.info(f"Загружено {rows} строк")
        
        cursor.close()
        conn.close()
        
        os.remove(local_path)
        
        return rows
        
    except Exception as e:
        logger.error(f"Ошибка: {e}")
        raise

def validate_data_integrity():
    """Валидация данных после загрузки"""
    try:
        conn = get_vertica_connection()
        cursor = conn.cursor()
        
        tables = ['users', 'groups', 'dialogs']
        results = {}
        
        for table in tables:
            full_table = f"{VERTICA_CONFIG['schema']}.{table}"
            
            # Проверяем количество строк
            cursor.execute(f"SELECT COUNT(*) FROM {full_table}")
            count = cursor.fetchone()[0]
            
            # Проверяем наличие NULL в ключевых полях
            if table == 'users':
                cursor.execute(f"SELECT COUNT(*) FROM {full_table} WHERE id IS NULL")
                null_ids = cursor.fetchone()[0]
            elif table == 'groups':
                cursor.execute(f"SELECT COUNT(*) FROM {full_table} WHERE id IS NULL")
                null_ids = cursor.fetchone()[0]
            elif table == 'dialogs':
                cursor.execute(f"SELECT COUNT(*) FROM {full_table} WHERE message_id IS NULL")
                null_ids = cursor.fetchone()[0]
            
            results[table] = {
                'row_count': count,
                'null_ids': null_ids,
                'is_valid': null_ids == 0
            }
        
        cursor.close()
        conn.close()
        
        logger.info("=" * 60)
        logger.info("ВАЛИДАЦИЯ ДАННЫХ В STAGING СЛОЕ")
        logger.info("=" * 60)
        
        for table, res in results.items():
            status = "✅" if res['is_valid'] else "❌"
            logger.info(f"{status} Таблица {table}:")
            logger.info(f"   Строк: {res['row_count']}")
            logger.info(f"   NULL в ключевых полях: {res['null_ids']}")
        
        return results
        
    except Exception as e:
        logger.error(f"Ошибка при валидации данных: {e}")
        return {}
@dag(
    schedule_interval=None,
    start_date=pendulum.parse('2022-07-13'),
    catchup=False,
    tags=['sprint6', 's3', 'vertica', 'staging'],
    dag_id='final_project_sprint6_dag_s3_to_vertica_stg',
    default_args={
        'owner': 'airflow',
        'retries': 2,
        'retry_delay': pendulum.duration(minutes=5),
    },
)
def sprint6_dag_s3_to_vertica_stg():
    
    BUCKET_NAME = 'sprint6'
    
    
    # загружаем данные
    load_group_log = PythonOperator(
        task_id='load_group_log',
        python_callable=s3_to_vertica_stg,
        op_kwargs={
            'bucket': BUCKET_NAME,
            'key': 'group_log.csv',
            'table_name': 'group_log'
        },
    )
    # Валидация данных
    validate_data = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data_integrity,
    )
   
    
    # Устанавливаем зависимости: все загрузки -> логирование
    load_group_log >> validate_data
    

dag = sprint6_dag_s3_to_vertica_stg()