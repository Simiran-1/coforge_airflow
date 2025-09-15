from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import requests
import os

# -------------------------
# Config
# -------------------------
DATA_DIR = "/opt/airflow/data"
os.makedirs(DATA_DIR, exist_ok=True)
OUTPUT_FILE = os.path.join(DATA_DIR, "yellow_tripdata.parquet")

# Example dataset (replace with latest)
YELLOW_TAXI_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"


# Function to download the latest yellow taxi data
def fetch_yellow_taxi_data(**kwargs):
    response = requests.get(YELLOW_TAXI_URL, stream=True)
    with open(OUTPUT_FILE, "wb") as f:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
    print(f"Downloaded dataset to {OUTPUT_FILE}")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="yellow_taxi_pipeline",
    default_args=default_args,
    description="ETL pipeline for NYC Yellow Taxi data",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
) as dag:

    # Task 1: Download dataset
    download_task = PythonOperator(
        task_id="download_data",
        python_callable=fetch_yellow_taxi_data,
    )

    # Task 2: Run Spark ETL
    etl_task = BashOperator(
        task_id="spark_etl",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "--jars /opt/airflow/spark_jobs/mysql-connector-j-8.0.33.jar "
            "/opt/airflow/spark_jobs/etl_yellow_taxi.py "
            f"{OUTPUT_FILE} "
            "jdbc:mysql://mysql:3306/airflow_db "
            "airflow airflow"
        ),
    )

    download_task >> etl_task
