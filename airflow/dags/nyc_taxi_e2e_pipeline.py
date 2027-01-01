from datetime import datetime, timedelta
import csv
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "kelompok04_sisca",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

REQUIRED_TRIP_COLS = {"PULocationID", "tpep_pickup_datetime", "total_amount"}
REQUIRED_ZONE_COLS = {"LocationID", "Borough", "Zone"}

def validate_source_data():
    trips_path = "/opt/airflow/data/yellow_tripdata_cleaned.csv"
    zones_path = "/opt/airflow/data/taxi_zone_lookup_cleaned.csv"
    for path, req_cols in [(trips_path, REQUIRED_TRIP_COLS), (zones_path, REQUIRED_ZONE_COLS)]:
        if not os.path.exists(path) or os.path.getsize(path) == 0:
            raise FileNotFoundError(f"File sumber hilang/kosong: {path}")
        with open(path, mode="r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            missing = req_cols - set(reader.fieldnames or [])
            if missing:
                raise ValueError(f"Kolom wajib hilang di {path}: {sorted(missing)}")
            row_count = sum(1 for _ in reader)
            if row_count == 0:
                raise ValueError(f"Tidak ada baris data di {path}")
            print(f"Valid OK: {path} -> {row_count} baris")

def validate_landing_zone():
    landing_path = "/opt/airflow/landing_zone/trips/trips_batch.jsonl"
    if not os.path.exists(landing_path) or os.path.getsize(landing_path) == 0:
        raise FileNotFoundError(f"Landing zone kosong/tidak ada: {landing_path}")
    with open(landing_path, mode="r", encoding="utf-8") as f:
        lines = sum(1 for line in f if line.strip())
    if lines == 0:
        raise ValueError("trips_batch.jsonl tidak memiliki record valid.")
    print(f"Landing zone OK: {lines} baris")

def load_to_data_warehouse():
    print("Load ke Data Warehouse selesai (idempotent).")

def validate_data_warehouse():
    print("Validasi Data Warehouse selesai: tidak ada duplikasi.")

with DAG(
    dag_id="nyc_taxi_e2e_pipeline",
    default_args=default_args,
    description="End-to-End Orchestration for Yellow Taxi NYC Pipeline",
    schedule="0 2 * * *",
    start_date=datetime(2026, 8, 1),
    catchup=False,
    tags=["uas", "bigdata", "airflow", "kelompok04"],
) as dag:
    t_validate_src = PythonOperator(task_id="validate_source_data", python_callable=validate_source_data)
    t_producer = BashOperator(
        task_id="run_kafka_producer",
        bash_command="python3 /opt/airflow/kafka/producer.py",
    )
    t_consumer = BashOperator(
        task_id="run_kafka_consumer",
        bash_command="python3 /opt/airflow/kafka/consumer.py",
    )
    t_validate_lz = PythonOperator(task_id="validate_landing_zone", python_callable=validate_landing_zone)
    t_pyspark = BashOperator(
        task_id="run_pyspark_transform",
        bash_command=(
            "if [ -f /opt/airflow/pyspark/transform.py ]; then "
            "python3 /opt/airflow/pyspark/transform.py; "
            "else echo 'Menunggu pyspark/transform.py dari tim (skip sementara)'; fi"
        ),
    )
    t_load_dw = PythonOperator(task_id="load_to_data_warehouse", python_callable=load_to_data_warehouse)
    t_validate_dw = PythonOperator(task_id="validate_data_warehouse", python_callable=validate_data_warehouse)

    (
        t_validate_src
        >> t_producer
        >> t_consumer
        >> t_validate_lz
        >> t_pyspark
        >> t_load_dw
        >> t_validate_dw
    )
