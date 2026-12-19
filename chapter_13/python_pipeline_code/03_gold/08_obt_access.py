from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="workspace.gold.obt_access",
    comment="One-big-table of website accesses by location, address, and day, with the calendar and the quantities of accesses, users, and sales.",
    table_properties={"quality": "gold"},
)
def obt_access():
    # Sales counted per access before the join, so the accesses are not multiplied.
    sales_per_access = (
        spark.read.table("workspace.silver.tb_sales")
        .where((F.col("source") == "API") & F.col("access_id").isNotNull())
        .groupBy("access_id")
        .agg(F.count("*").alias("qty_sales"))
    )

    # Accesses, users, and sales per location, IP address, and day.
    accesses = (
        spark.read.table("workspace.silver.tb_access").alias("a")
        .join(sales_per_access.alias("s"), F.col("s.access_id") == F.col("a.access_id"), "left")
        .groupBy(
            "a.access_location",
            "a.ip_address",
            F.col("a.access_timestamp").cast("date").alias("access_date"),
        )
        .agg(
            F.count("*").alias("qty_access"),
            F.count_if(F.col("a.user_uuid").isNotNull()).alias("qty_user"),
            F.coalesce(F.sum("s.qty_sales"), F.lit(0)).alias("qty_sold"),
        )
        .alias("x")
    )

    return (
        accesses
        .join(
            spark.read.table("workspace.gold.dim_date").alias("d"),
            F.col("d.full_date") == F.col("x.access_date"),
            "left",
        )
        .select(
            "x.access_location",
            "x.ip_address",
            "x.access_date",
            "d.year",
            "d.month",
            "d.month_name",
            "d.day_of_month",
            "d.weekday_name",
            "d.day_of_week",
            "d.is_weekday",
            "d.day_of_year",
            "d.is_last_day_of_month",
            "d.week_of_year",
            "d.semester",
            "d.quarter",
            "d.bimester",
            "x.qty_access",
            "x.qty_user",
            "x.qty_sold",
        )
    )
