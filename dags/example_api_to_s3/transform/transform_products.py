"""
Transform the extracted product data
"""
import logging


def transform_data(**context):
    """
    Transform the extracted data:
    - Select only: id, title, price, rating, image
    - Rename title to product_name
    - Add status field with value 'active'
    
    Args:
        **context: Airflow context dictionary
        
    Returns:
        list: List of transformed product dictionaries
    """
    logging.info("Starting data transformation")
    
    # Pull data from previous task
    ti = context['ti']
    products = ti.xcom_pull(task_ids='extract_data')
    
    if not products:
        logging.warning("No products found in previous step")
        return []
    
    transformed_products = []
    
    for product in products:
        # Extract only required fields
        transformed_product = {
            'id': product.get('id'),
            'product_name': product.get('title'),  # Rename title to product_name
            'price': product.get('price'),
            'rating': product.get('rating'),
            'image': product.get('thumbnail') or (product.get('images', [])[0] if product.get('images') else None),
            'status': 'active'  # Add status field
        }
        transformed_products.append(transformed_product)
    
    logging.info(f"Successfully transformed {len(transformed_products)} products")
    
    # Store transformed data in XCom
    return transformed_products

