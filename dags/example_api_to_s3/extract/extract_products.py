"""
Extract data from the dummyjson.com/products API
"""
import requests
import logging


def extract_data(**context):
    """
    Extract data from the dummyjson.com/products API
    
    Args:
        **context: Airflow context dictionary
        
    Returns:
        list: List of product dictionaries
    """
    logging.info("Starting data extraction from dummyjson.com/products")
    
    try:
        url = "https://dummyjson.com/products"
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        products = data.get('products', [])
        
        logging.info(f"Successfully extracted {len(products)} products")
        
        # Store the raw data in XCom for the next task
        return products
    
    except requests.exceptions.RequestException as e:
        logging.error(f"Error fetching data from API: {str(e)}")
        raise

