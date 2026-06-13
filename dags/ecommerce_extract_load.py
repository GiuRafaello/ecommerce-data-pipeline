from datetime import datetime, timedelta
import requests
import pandas as pd
from google.cloud import bigquery
from airflow import DAG
from airflow.operators.python import PythonOperator

GCP_PROJECT_ID = "ecommerce-data-pipeline-499213"
RAW_DATASET = "ecommerce_raw"
API_BASE_URL = "http://mock-ecommerce-api:8000"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _load_dataframe(df: pd.DataFrame, table_name: str, write_disposition: str):
    client = bigquery.Client(project=GCP_PROJECT_ID)
    table_id = f"{GCP_PROJECT_ID}.{RAW_DATASET}.{table_name}"

    job_config = bigquery.LoadJobConfig(
        write_disposition=write_disposition,
        autodetect=True,
    )

    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()
    print(f"Carregadas {len(df)} linhas em {table_id} ({write_disposition})")


def extract_load_products(**context):
    resp = requests.get(f"{API_BASE_URL}/products", timeout=30)
    resp.raise_for_status()
    df = pd.DataFrame(resp.json())
    df["_loaded_at"] = datetime.utcnow()
    _load_dataframe(df, "products", "WRITE_TRUNCATE")


def extract_load_customers(**context):
    resp = requests.get(f"{API_BASE_URL}/customers", timeout=30)
    resp.raise_for_status()
    df = pd.DataFrame(resp.json())
    df["_loaded_at"] = datetime.utcnow()
    _load_dataframe(df, "customers", "WRITE_TRUNCATE")


def extract_load_orders(**context):
    ds = context["ds"]  # data de execução, formato YYYY-MM-DD
    resp = requests.get(f"{API_BASE_URL}/orders", params={"date": ds}, timeout=30)
    resp.raise_for_status()
    df = pd.DataFrame(resp.json())
    df["_loaded_at"] = datetime.utcnow()
    _load_dataframe(df, "orders", "WRITE_APPEND")


with DAG(
    dag_id="ecommerce_extract_load",
    description="Extrai produtos, clientes e pedidos da mock API e carrega no BigQuery (raw)",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["ecommerce", "extract-load", "bigquery"],
) as dag:

    task_products = PythonOperator(
        task_id="extract_load_products",
        python_callable=extract_load_products,
    )

    task_customers = PythonOperator(
        task_id="extract_load_customers",
        python_callable=extract_load_customers,
    )

    task_orders = PythonOperator(
        task_id="extract_load_orders",
        python_callable=extract_load_orders,
    )

    [task_products, task_customers] >> task_orders
