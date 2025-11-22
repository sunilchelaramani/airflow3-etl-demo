"""
ETL Pipeline DAG for extracting products from dummyjson.com and loading to S3
"""
import sys
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Add current directory to path for imports
# This allows importing from extract, transform, load, and include subdirectories
current_dir = os.path.dirname(os.path.abspath(__file__))
if current_dir not in sys.path:
    sys.path.insert(0, current_dir)

# Import ETL functions from separate modules
from extract import extract_data
from transform import transform_data
from load import load_to_s3

# Import notification functions using direct import statement
# Since current_dir (example_api_to_s3) is in sys.path, we can import include directly
from include.notifications.discord_notifications import (
        send_dag_success_notification,
        send_dag_failure_notification
    )


# Default arguments for the DAG
default_args = {
    'owner': 'goteam',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# Define the DAG
dag = DAG(
    'example_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline to fetch products from dummyjson.com and load to S3',
    schedule=timedelta(days=1),  # Run daily (Airflow 3.0+ uses 'schedule' instead of 'schedule_interval')
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'products', 's3'],
    on_success_callback=send_dag_success_notification,
    on_failure_callback=send_dag_failure_notification,
)


# Define tasks
extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_data,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_to_s3',
    python_callable=load_to_s3,
    dag=dag,
)

# Set task dependencies
extract_task >> transform_task >> load_task

