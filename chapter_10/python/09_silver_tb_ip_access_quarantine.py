from pyspark import pipelines as dp
from pyspark.sql import functions as F


rules = {
    # Option 1 - merge all expectations to have a single name in the event log
    "quarantined_row": "ip_address != '999.999.999.999' AND access_point != 'unknown'",
    # Option 2 - keep the expectations separate, with one entry per name
    "valid_ip_address": "ip_address != '999.999.999.999'",
    "known_access_point": "access_point != 'unknown'",
}


@dp.table(
    name="tb_ip_access_quarantine",
    private=True,
    partition_cols=["is_quarantined"],
)
@dp.expect_all(rules)
def tb_ip_access_quarantine():
    return spark.readStream.table("tb_ip_access").withColumn(
        "is_quarantined",
        F.expr("NOT ((ip_address != '999.999.999.999') AND (access_point != 'unknown'))"),
    )


@dp.temporary_view(name="vw_ip_access_valid")
def vw_ip_access_valid():
    return spark.read.table("tb_ip_access_quarantine").where("is_quarantined = FALSE")


@dp.temporary_view(name="vw_ip_access_invalid")
def vw_ip_access_invalid():
    return spark.read.table("tb_ip_access_quarantine").where("is_quarantined = TRUE")


@dp.materialized_view(
    name="mv_ip_access_valid",
    table_properties={"quality": "silver"},
)
def mv_ip_access_valid():
    return spark.read.table("vw_ip_access_valid").drop("is_quarantined")


@dp.materialized_view(
    name="mv_ip_access_invalid",
    table_properties={"quality": "silver"},
)
def mv_ip_access_invalid():
    return spark.read.table("vw_ip_access_invalid").drop("is_quarantined")
