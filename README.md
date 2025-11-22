# Airflow 3 ETL Demo

This project demonstrates a modular ETL pipeline using Apache Airflow 3.x. It extracts product data from [dummyjson.com/products](https://dummyjson.com/products), transforms it, and loads the results to Amazon S3. Notifications are sent to Discord on DAG success/failure.

## Project Structure
```
dags/
	sample_api_to_s3/
		extract/
			extract_products.py   # Extracts product data from API
		transform/
			transform_products.py # Transforms product data
		load/
			load_to_s3.py         # Loads data to S3
		include/
			notifications/
				discord_notifications.py # Discord notification utilities
		test_etl_pipeline.py    # Airflow DAG definition
```

## ETL Pipeline Steps
1. **Extract**: Fetches product data from dummyjson.com/products
2. **Transform**: Selects and renames fields, adds status
3. **Load**: Saves transformed data to S3 bucket
4. **Notify**: Sends Discord notifications on DAG success/failure

## Airflow Installation (Docker Compose)
To run this project, install Apache Airflow using Docker Compose. Follow the official instructions:

- [Airflow Docker Compose Setup](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)

### Quick Start
1. Clone this repo and navigate to the project folder.
2. Follow the Airflow Docker Compose guide to set up Airflow 3.x.
3. Install Python dependencies:
	 ```bash
	 pip install -r requirements.txt
	 ```
4. Place your AWS credentials and Airflow connections as needed.
5. Start Airflow and trigger the DAG `test_etl_pipeline`.

## Requirements
- Python 3.8+
- Apache Airflow 3.x
- Docker & Docker Compose
- AWS S3 access
- Discord webhook (for notifications)

## Customization
- Update the Discord webhook URL in `discord_notifications.py`.
- Configure S3 connection in Airflow (connection id: `s3_data_pipeline`).
- Alternatively you can hard bucket name in load_to_s3.py

## License
MIT
