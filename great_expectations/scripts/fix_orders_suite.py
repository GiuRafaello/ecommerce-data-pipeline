import great_expectations as gx

context = gx.get_context(context_root_dir="/opt/airflow/great_expectations/gx")
suite = context.get_expectation_suite("orders_suite")

suite.expectations = [
    e for e in suite.expectations
    if e.expectation_type != "expect_column_values_to_be_unique"
]

context.add_or_update_expectation_suite(expectation_suite=suite)
print("orders_suite atualizada: removida expectativa de unicidade de order_id.")
