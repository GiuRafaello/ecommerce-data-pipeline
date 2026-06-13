from datetime import datetime, timedelta
import gspread
import pandas as pd
from google.cloud import bigquery
from google.oauth2.service_account import Credentials
from airflow import DAG
from airflow.operators.python import PythonOperator

GCP_PROJECT_ID = "ecommerce-data-pipeline-499213"
RAW_DATASET = "ecommerce_raw"
CREDENTIALS_PATH = "/opt/airflow/include/gcp/gcp-credentials.json"
SPREADSHEET_ID = "1CdgVztttDVRle7bUYstvEZRqOJ_HN5gHd7HlCwrb8Bg"
WORKSHEET_NAME = "metas_receita"

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets.readonly",
]

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def extract_load_revenue_goals(**context):
    creds = Credentials.from_service_account_file(CREDENTIALS_PATH, scopes=SCOPES)
    gc = gspread.authorize(creds)

    sh = gc.open_by_key(SPREADSHEET_ID)
    worksheet = sh.worksheet(WORKSHEET_NAME)
    records = worksheet.get_all_records()

    df = pd.DataFrame(records)
    df["_loaded_at"] = datetime.utcnow()

    client = bigquery.Client(project=GCP_PROJECT_ID)
    table_id = f"{GCP_PROJECT_ID}.{RAW_DATASET}.sheets_revenue_goals"

    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_TRUNCATE",
        autodetect=True,
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()
    print(f"Carregadas {len(df)} linhas em {table_id}")


with DAG(
    dag_id="sheets_extract_load",
    description="Extrai metas de receita do Google Sheets e carrega no BigQuery (raw)",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["sheets", "extract-load", "bigquery"],
) as dag:

    task_revenue_goals = PythonOperator(
        task_id="extract_load_revenue_goals",
        python_callable=extract_load_revenue_goals,
    )
