import great_expectations as gx
from great_expectations.checkpoint import Checkpoint

context = gx.get_context(context_root_dir="/opt/airflow/great_expectations/gx")
datasource = context.get_datasource("bigquery_raw")

validations = [
    {"batch_request": datasource.get_asset("orders_asset").build_batch_request(), "expectation_suite_name": "orders_suite"},
    {"batch_request": datasource.get_asset("products_asset").build_batch_request(), "expectation_suite_name": "products_suite"},
    {"batch_request": datasource.get_asset("customers_asset").build_batch_request(), "expectation_suite_name": "customers_suite"},
    {"batch_request": datasource.get_asset("meta_ads_insights_asset").build_batch_request(), "expectation_suite_name": "meta_ads_insights_suite"},
    {"batch_request": datasource.get_asset("bcb_usd_brl_asset").build_batch_request(), "expectation_suite_name": "bcb_usd_brl_suite"},
]

action_list = [
    {
        "name": "store_validation_result",
        "action": {"class_name": "StoreValidationResultAction"},
    },
    {
        "name": "update_data_docs",
        "action": {"class_name": "UpdateDataDocsAction"},
    },
]

checkpoint = Checkpoint(
    name="raw_data_checkpoint",
    run_name_template="%Y%m%d-%H%M%S-raw-checkpoint",
    data_context=context,
    validations=validations,
    action_list=action_list,
)

context.add_or_update_checkpoint(checkpoint=checkpoint)
print("Checkpoint 'raw_data_checkpoint' criado com sucesso.")
