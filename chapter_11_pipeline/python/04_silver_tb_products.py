from pyspark import pipelines as dp
from pyspark.sql.functions import expr


dp.create_streaming_table(
    name="tb_silver_products",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    name="tb_silver_products_flow",
    target="tb_silver_products",
    source="tb_products",
    keys=["product_uuid"],
    apply_as_deletes=expr("__END_AT IS NOT NULL AND __END_AT.SysStartTime IS NULL"),
    sequence_by="SysStartTime",
    except_column_list=["__START_AT", "__END_AT"],
    stored_as_scd_type=1,
)
