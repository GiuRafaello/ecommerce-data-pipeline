from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import great_expectations as gx

GE_CONTEXT_DIR = "/opt/airflow/great_expectations/gx"

default_args = {
    "owner": "airflow",
    "retries": 0,
}


def run_ge_checkpoint(**context):
    ge_context = gx.get_context(context_root_dir=GE_CONTEXT_DIR)
    result = ge_context.run_checkpoint(checkpoint_name="raw_data_checkpoint")

    if not result.success:
        failed = []
        for run_result in result.run_results.values():
            validation_result = run_result["validation_result"]
            suite_name = validation_result.meta["expectation_suite_name"]
            for r in validation_result.results:
                if not r.success:
                    failed.append(f"{suite_name}: {r.expectation_config.expectation_type} ({r.expectation_config.kwargs})")

        raise ValueError("Great Expectations checkpoint falhou:\n" + "\n".join(failed))

    print("Great Expectations checkpoint: todas as expectativas passaram.")


with DAG(
    dag_id="data_quality_checks",
    description="Roda o checkpoint do Great Expectations sobre as tabelas raw",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule=None,
    catchup=False,
    tags=["great-expectations", "data-quality"],
) as dag:

    task_run_checkpoint = PythonOperator(
        task_id="run_raw_data_checkpoint",
        python_callable=run_ge_checkpoint,
    )
