"""
Load transformed data to S3
"""
import json
import logging
from datetime import datetime
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable


def load_to_s3(**context):
    """
    Load transformed data to S3
    
    Args:
        **context: Airflow context dictionary
    """
    logging.info("Starting data load to S3")
    
    # Pull transformed data from previous task
    ti = context['ti']
    transformed_products = ti.xcom_pull(task_ids='transform_data')
    
    if not transformed_products:
        logging.warning("No transformed data found to load")
        return
    
    # Convert to JSON string
    json_data = json.dumps(transformed_products, indent=2)
    
    # Generate filename with timestamp
    # In Airflow 3.x, use data_interval_start or logical_date instead of execution_date
    execution_date = context.get('data_interval_start') or context.get('logical_date') or ti.logical_date
    filename = f"products_{execution_date.strftime('%Y%m%d_%H%M%S')}.json"
    s3_key = f"products/{filename}"
    
    # Initialize S3 hook using the connection name
    s3_hook = S3Hook(aws_conn_id='s3_data_pipeline')
    
    try:
        # Get bucket name from Airflow Variable, or use default
        # Set this variable in Airflow UI: Admin -> Variables -> Add
        # Key: s3_bucket_name, Value: your-bucket-name
        try:
            bucket_name = Variable.get('s3_bucket_name')
        except Exception:
            # If variable doesn't exist, use default
            bucket_name = 'etl-pipelines-demo-bucket'
            logging.info(f"S3 bucket name variable not found, using default: {bucket_name}")
        
        logging.info(f"Using S3 bucket: {bucket_name}")
        
        s3_hook.load_string(
            string_data=json_data,
            key=s3_key,
            bucket_name=bucket_name,
            replace=True
        )
        
        logging.info(f"Successfully loaded {len(transformed_products)} products to S3: s3://{bucket_name}/{s3_key}")
    
    except Exception as e:
        logging.error(f"Error loading data to S3: {str(e)}")
        raise

