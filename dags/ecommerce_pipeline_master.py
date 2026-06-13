from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
import great_expectations as gx

GE_CONTEXT_DIR = "/opt/airflow/great_expectations/gx"
DBT_PROJECT_DIR = "/opt/airflow/dbt/ecommerce_dbt"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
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
                    failed.append(f"{suite_name}: {r.expectation_config.expectation_type}")
        raise ValueError("Great Expectations checkpoint falhou:\n" + "\n".join(failed))

    print("Great Expectations checkpoint: todas as expectativas passaram.")


with DAG(
    dag_id="ecommerce_pipeline_master",
    description="DAG mestre: extracao -> qualidade -> transformacao (dbt)",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["master", "orchestration"],
) as dag:

    extract_ecommerce = TriggerDagRunOperator(
        task_id="extract_ecommerce",
        trigger_dag_id="ecommerce_extract_load",
        wait_for_completion=True,
        poke_interval=10,
    )

    extract_meta_ads = TriggerDagRunOperator(
        task_id="extract_meta_ads",
        trigger_dag_id="meta_ads_extract_load",
        wait_for_completion=True,
        poke_interval=10,
    )

    extract_bcb = TriggerDagRunOperator(
        task_id="extract_bcb",
        trigger_dag_id="bcb_extract_load",
        wait_for_completion=True,
        poke_interval=10,
    )

    extract_sheets = TriggerDagRunOperator(
        task_id="extract_sheets",
        trigger_dag_id="sheets_extract_load",
        wait_for_completion=True,
        poke_interval=10,
    )

    data_quality_check = PythonOperator(
        task_id="run_data_quality_checkpoint",
        python_callable=run_ge_checkpoint,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"DBT_PROFILES_DIR={DBT_PROJECT_DIR} dbt run"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"DBT_PROFILES_DIR={DBT_PROJECT_DIR} dbt test"
        ),
    )

    [extract_ecommerce, extract_meta_ads, extract_bcb, extract_sheets] >> data_quality_check >> dbt_run >> dbt_test
