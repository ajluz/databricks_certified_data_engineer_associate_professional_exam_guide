from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="workspace.gold.dim_codes",
    comment="Junk dimension: one row per possible combination of source, access location, payment method, and discount percentage, with a stable surrogate key and the members -1 and -2.",
    table_properties={"quality": "gold"},
)
def dim_codes():
    tb_sales = spark.read.table("workspace.silver.tb_sales")
    sources = tb_sales.select(F.col("source").alias("user_source")).distinct()
    locations = (
        spark.read.table("workspace.silver.tb_access")
        .select("access_location")
        .union(spark.sql("SELECT 'Unknown' AS access_location"))
        .distinct()
    )
    payment_methods = tb_sales.select(
        F.coalesce("payment_method", F.lit("Unknown")).alias("payment_method")
    ).distinct()
    discounts = tb_sales.select(
        F.coalesce("discount_percentage", F.lit("Not applicable")).alias("discount_percentage")
    ).distinct()

    # Every combination of the distinct values of each code; a FILE sale has no access or payment method.
    is_file = F.col("user_source") == "FILE"
    combinations = (
        sources.crossJoin(locations).crossJoin(payment_methods).crossJoin(discounts)
        .select(
            "user_source",
            F.when(is_file, "Not applicable").otherwise(F.col("access_location")).alias("access_location"),
            F.when(is_file, "Not applicable").otherwise(F.col("payment_method")).alias("payment_method"),
            "discount_percentage",
        )
        .distinct()
    )

    # Default members.
    members = spark.sql("""
        SELECT CAST(-1 AS BIGINT) AS sk_codes, 'Unknown' AS user_source, 'Unknown' AS access_location,
               'Unknown' AS payment_method, 'Unknown' AS discount_percentage, current_timestamp() AS load_date
        UNION ALL
        SELECT CAST(-2 AS BIGINT), 'Not applicable', 'Not applicable', 'Not applicable', 'Not applicable',
               current_timestamp()
    """)

    return combinations.select(
        F.xxhash64("user_source", "access_location", "payment_method", "discount_percentage")
        .bitwiseAND(9223372036854775807)
        .alias("sk_codes"),
        "user_source",
        "access_location",
        "payment_method",
        "discount_percentage",
        F.current_timestamp().alias("load_date"),
    ).unionByName(members)
