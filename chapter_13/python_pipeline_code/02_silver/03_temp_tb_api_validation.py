from pyspark import pipelines as dp
from pyspark.sql import functions as F


# Expectations without a drop or fail action only count the violations: every event is kept.
rules = {
    "invalid_course": (
        "payload.product_info.product_name IS NULL"
        " OR payload.product_info.product_name != 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'"
    ),
    "invalid_amount": (
        "payload.payment_info.amount IS NULL"
        " OR CAST(payload.payment_info.amount AS DECIMAL(9,2)) != 0"
    ),
    "invalid_payment_method": (
        "payload.payment_info.payment_method IS NULL"
        " OR payload.payment_info.payment_method != '-----'"
    ),
}


@dp.table(
    name="workspace.silver.temp_tb_api_validation",
    comment="Validated API events: each event of the boundary view, unchanged, with the violated rules and the is_invalid_record flag.",
    private=True,
    partition_cols=["is_invalid_record"],
    table_properties={"quality": "silver"},
)
@dp.expect_all(rules)
def temp_tb_api_validation():
    # The same rules, recorded in each event as the list of rules it broke.
    violated_rules = F.filter(
        F.array(*[F.when(~F.expr(condition), F.lit(rule)) for rule, condition in rules.items()]),
        lambda rule: rule.isNotNull(),
    )
    return (
        spark.readStream.table("vw_bronze_api_data")
        .withColumn("violated_rules", violated_rules)
        .withColumn("is_invalid_record", F.size("violated_rules") > 0)
        .withColumn("source", F.lit("API"))
        .withColumn("load_date", F.current_timestamp())
    )
