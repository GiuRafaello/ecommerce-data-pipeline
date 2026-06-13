from datetime import datetime, timedelta
import requests
import pandas as pd
from google.cloud import bigquery
from airflow import DAG
from airflow.operators.python import PythonOperator

GCP_PROJECT_ID = "ecommerce-data-pipeline-499213"
RAW_DATASET = "ecommerce_raw"
API_BASE_URL = "http://mock-meta-ads-api:8000"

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


def extract_load_campaigns(**context):
    resp = requests.get(f"{API_BASE_URL}/campaigns", timeout=30)
    resp.raise_for_status()
    df = pd.DataFrame(resp.json())
    df["_loaded_at"] = datetime.utcnow()
    _load_dataframe(df, "meta_ads_campaigns", "WRITE_TRUNCATE")


def extract_load_insights(**context):
    ds = context["ds"]
    resp = requests.get(f"{API_BASE_URL}/insights", params={"date": ds}, timeout=30)
    resp.raise_for_status()
    df = pd.DataFrame(resp.json())
    df["_loaded_at"] = datetime.utcnow()
    _load_dataframe(df, "meta_ads_insights", "WRITE_APPEND")


with DAG(
    dag_id="meta_ads_extract_load",
    description="Extrai campanhas e insights da mock Meta Ads API e carrega no BigQuery (raw)",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["meta-ads", "extract-load", "bigquery"],
) as dag:

    task_campaigns = PythonOperator(
        task_id="extract_load_campaigns",
        python_callable=extract_load_campaigns,
    )

    task_insights = PythonOperator(
        task_id="extract_load_insights",
        python_callable=extract_load_insights,
    )

    task_campaigns >> task_insights
