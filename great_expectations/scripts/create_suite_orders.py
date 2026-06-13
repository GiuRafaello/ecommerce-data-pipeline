import great_expectations as gx

context = gx.get_context(context_root_dir="/opt/airflow/great_expectations/gx")

suite_name = "orders_suite"
context.add_or_update_expectation_suite(expectation_suite_name=suite_name)

datasource = context.get_datasource("bigquery_raw")
asset_name = "orders_asset"

try:
    data_asset = datasource.add_table_asset(name=asset_name, table_name="orders")
except Exception:
    data_asset = datasource.get_asset(asset_name)

batch_request = data_asset.build_batch_request()

validator = context.get_validator(
    batch_request=batch_request,
    expectation_suite_name=suite_name,
)

validator.expect_column_values_to_not_be_null("order_id")
validator.expect_column_values_to_be_unique("order_id")
validator.expect_column_values_to_not_be_null("customer_id")
validator.expect_column_values_to_not_be_null("product_id")
validator.expect_column_values_to_be_between("quantity", min_value=1, max_value=100)
validator.expect_column_values_to_be_between("total_amount", min_value=0)
validator.expect_column_values_to_be_in_set(
    "status", ["completed", "cancelled", "pending"]
)

validator.save_expectation_suite(discard_failed_expectations=False)
print(f"Suite '{suite_name}' criada/atualizada com sucesso.")
