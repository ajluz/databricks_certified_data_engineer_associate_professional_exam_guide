from pyspark import pipelines as dp


dp.create_streaming_table(
    name="workspace.silver.tb_sales",
    comment="Website sales (API) and corporate purchases of the partner companies (FILE).",
    table_properties={"quality": "silver"},
    expect_all={
        "check_sale_uuid": "sale_uuid IS NOT NULL",
        "check_user_uuid": "user_uuid IS NOT NULL",
        "check_course_name": "course_name IS NOT NULL",
        "check_sale_date": "sale_date IS NOT NULL",
        "check_amount_paid": "amount_paid IS NOT NULL AND amount_paid > 0",
    },
)


# One append flow per source writes into the same table, instead of a union.
@dp.append_flow(target="workspace.silver.tb_sales", name="silver_tb_sales_api_flow")
def silver_tb_sales_api_flow():
    return spark.readStream.table("vw_silver_tb_sales_api")


@dp.append_flow(target="workspace.silver.tb_sales", name="silver_tb_sales_files_flow")
def silver_tb_sales_files_flow():
    return spark.readStream.table("vw_silver_tb_sales_files")
