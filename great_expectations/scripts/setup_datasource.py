import great_expectations as gx

context = gx.get_context(context_root_dir="/opt/airflow/great_expectations/gx")

connection_string = (
    "bigquery://ecommerce-data-pipeline-499213/ecommerce_raw"
    "?credentials_path=/opt/airflow/include/gcp/gcp-credentials.json"
)

datasource_name = "bigquery_raw"

try:
    context.sources.add_sql(name=datasource_name, connection_string=connection_string)
    print(f"Datasource '{datasource_name}' criado com sucesso.")
except Exception as e:
    print(f"Aviso: {e}")
    print("Pode ser que o datasource ja exista. Continuando...")
