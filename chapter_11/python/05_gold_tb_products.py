from pyspark import pipelines as dp


@dp.temporary_view(name="vw_gold_products_members")
def vw_gold_products_members():
    members = spark.sql("""
        SELECT * FROM VALUES
          ('-1', 'Unknown', 'Unknown', CAST(NULL AS DECIMAL(10, 2)),
              TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31 23:59:59.999999'),
          ('-2', 'Not applicable', 'Not applicable', CAST(NULL AS DECIMAL(10, 2)),
              TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31 23:59:59.999999')
          AS t(product_uuid, product_name, level, base_price, SysStartTime, SysEndTime)
    """)
    return (
        spark.readStream.table("tb_products").alias("p")
        .crossJoin(members.alias("m"))
        .select("m.*")
    )


dp.create_streaming_table(
    name="tb_gold_products",
    table_properties={"quality": "gold"},
)

dp.create_auto_cdc_flow(
    name="tb_gold_products_members_flow",
    target="tb_gold_products",
    source="vw_gold_products_members",
    keys=["product_uuid"],
    sequence_by="SysStartTime",
    stored_as_scd_type=2,
    once=True,
)

dp.create_auto_cdc_flow(
    name="tb_gold_products_flow",
    target="tb_gold_products",
    source="tb_products",
    keys=["product_uuid"],
    sequence_by="SysStartTime",
    except_column_list=["__START_AT", "__END_AT"],
    stored_as_scd_type=2,
)
