from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(name="vw_ip_access_typed")
def vw_ip_access_typed():
    return spark.read.table("tb_ip_access").select(
        F.col("access_date").cast("timestamp").alias("access_date"),
        "ip_address",
        "access_point",
    )


@dp.materialized_view(
    name="mv_access_by_point",
    refresh_policy="incremental",
    table_properties={"quality": "gold"},
)
def mv_access_by_point():
    return (
        spark.read.table("vw_ip_access_typed")
        .groupBy("access_point")
        .agg(
            F.count("*").alias("qty_access"),
            F.min("access_date").alias("first_access"),
            F.max("access_date").alias("last_access"),
        )
    )
