from pyspark import pipelines as dp


dp.create_streaming_table(
    name="workspace.silver.tb_user",
    comment="Website users (API) and employees of the partner companies (FILE).",
    table_properties={"quality": "silver"},
    # Drop: the user is discarded, and tb_access and the sales views drop the rest of the event.
    expect_all_or_drop={
        "check_user_gender": "user_gender IS NOT NULL AND user_gender IN ('M', 'F')",
    },
    expect_all={
        "check_user_email": "user_email IS NOT NULL AND user_email LIKE '%@%'",
        "check_user_uuid": "user_uuid IS NOT NULL",
    },
)


# One append flow per source writes into the same table, instead of a union.
@dp.append_flow(target="workspace.silver.tb_user", name="silver_tb_user_api_flow")
def silver_tb_user_api_flow():
    return spark.readStream.table("vw_silver_tb_user_api")


@dp.append_flow(target="workspace.silver.tb_user", name="silver_tb_user_files_flow")
def silver_tb_user_files_flow():
    return spark.readStream.table("vw_silver_tb_user_files")
