from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="workspace.silver.tb_quarantine",
    comment="Quarantine of the API events rejected by the validation, unchanged, with the violated rules.",
    table_properties={"quality": "silver"},
)
@dp.expect("violated_rule_recorded", "size(violated_rules) > 0")
def tb_quarantine():
    return (
        spark.readStream.table("workspace.silver.temp_tb_api_validation")
        # Only the rejected events; the valid ones go on to tb_access, tb_user, and tb_sales.
        .where(F.col("is_invalid_record"))
        .withColumn("quarantine_load_date", F.current_timestamp())
    )
