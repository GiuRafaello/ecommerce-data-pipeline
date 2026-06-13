from datetime import datetime, timedelta
import requests
import pandas as pd
from google.cloud import bigquery
from airflow import DAG
from airflow.operators.python import PythonOperator

GCP_PROJECT_ID = "ecommerce-data-pipeline-499213"
RAW_DATASET = "ecommerce_raw"
SERIE_ID = 1  # Dolar comercial - venda

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def extract_load_usd_brl(**context):
    execution_date = datetime.strptime(context["ds"], "%Y-%m-%d")
    start_date = execution_date - timedelta(days=10)

    url = f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{SERIE_ID}/dados"
    params = {
        "formato": "json",
        "dataInicial": start_date.strftime("%d/%m/%Y"),
        "dataFinal": execution_date.strftime("%d/%m/%Y"),
    }

    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json()

    if not data:
        print("Nenhum dado retornado pelo Banco Central nesse periodo.")
        return

    df = pd.DataFrame(data)
    df["data"] = pd.to_datetime(df["data"], format="%d/%m/%Y").dt.date
    df["valor"] = df["valor"].astype(float)
    df = df.rename(columns={"data": "exchange_date", "valor": "usd_brl"})
    df["serie_id"] = SERIE_ID
    df["_loaded_at"] = datetime.utcnow()

    client = bigquery.Client(project=GCP_PROJECT_ID)
    table_id = f"{GCP_PROJECT_ID}.{RAW_DATASET}.bcb_usd_brl"

    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        autodetect=True,
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()
    print(f"Carregadas {len(df)} linhas em {table_id}")


with DAG(
    dag_id="bcb_extract_load",
    description="Extrai cotacao USD/BRL do Banco Central e carrega no BigQuery (raw)",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["bcb", "extract-load", "bigquery"],
) as dag:

    task_usd_brl = PythonOperator(
        task_id="extract_load_usd_brl",
        python_callable=extract_load_usd_brl,
    )
