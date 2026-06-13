import great_expectations as gx

context = gx.get_context(context_root_dir="/opt/airflow/great_expectations/gx")
datasource = context.get_datasource("bigquery_raw")


def get_or_create_asset(asset_name, table_name):
    try:
        return datasource.add_table_asset(name=asset_name, table_name=table_name)
    except Exception:
        return datasource.get_asset(asset_name)


def build_validator(suite_name, asset_name, table_name):
    context.add_or_update_expectation_suite(expectation_suite_name=suite_name)
    asset = get_or_create_asset(asset_name, table_name)
    batch_request = asset.build_batch_request()
    return context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=suite_name,
    )


# --- products ---
v = build_validator("products_suite", "products_asset", "products")
v.expect_column_values_to_not_be_null("product_id")
v.expect_column_values_to_be_unique("product_id")
v.expect_column_values_to_be_between("price", min_value=0)
v.expect_column_values_to_be_between("cost", min_value=0)
v.save_expectation_suite(discard_failed_expectations=False)
print("products_suite ok")


# --- customers ---
v = build_validator("customers_suite", "customers_asset", "customers")
v.expect_column_values_to_not_be_null("customer_id")
v.expect_column_values_to_be_unique("customer_id")
v.expect_column_values_to_not_be_null("email")
v.expect_column_values_to_be_in_set(
    "acquisition_channel",
    ["organic", "paid_social", "paid_search", "email", "referral"],
)
v.save_expectation_suite(discard_failed_expectations=False)
print("customers_suite ok")


# --- meta_ads_insights ---
v = build_validator("meta_ads_insights_suite", "meta_ads_insights_asset", "meta_ads_insights")
v.expect_column_values_to_not_be_null("campaign_id")
v.expect_column_values_to_be_between("spend", min_value=0)
v.expect_column_values_to_be_between("impressions", min_value=0)
v.expect_column_values_to_be_between("clicks", min_value=0)
v.expect_column_values_to_be_between("conversions", min_value=0)
v.save_expectation_suite(discard_failed_expectations=False)
print("meta_ads_insights_suite ok")


# --- bcb_usd_brl ---
v = build_validator("bcb_usd_brl_suite", "bcb_usd_brl_asset", "bcb_usd_brl")
v.expect_column_values_to_not_be_null("exchange_date")
v.expect_column_values_to_be_between("usd_brl", min_value=2, max_value=15)
v.save_expectation_suite(discard_failed_expectations=False)
print("bcb_usd_brl_suite ok")
