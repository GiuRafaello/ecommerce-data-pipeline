import great_expectations as gx

context = gx.get_context(context_root_dir="/opt/airflow/great_expectations/gx")
result = context.run_checkpoint(checkpoint_name="raw_data_checkpoint")

for run_result in result.run_results.values():
    validation_result = run_result["validation_result"]
    suite_name = validation_result.meta["expectation_suite_name"]
    for r in validation_result.results:
        if not r.success:
            print(f"[{suite_name}] FALHOU: {r.expectation_config.expectation_type}")
            print(f"   kwargs: {r.expectation_config.kwargs}")
            print(f"   resultado: {r.result}")
            print()
