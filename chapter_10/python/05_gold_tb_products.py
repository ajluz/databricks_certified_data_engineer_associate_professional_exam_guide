from pyspark import pipelines as dp


dp.create_streaming_table(
    name="tb_gold_products",
    table_properties={"quality": "gold"},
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
