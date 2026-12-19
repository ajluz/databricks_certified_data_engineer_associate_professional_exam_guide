from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.table(
    name="workspace.gold.fact_sales",
    comment="Sales fact: one row per sale of silver.tb_sales, with the keys of date, codes, course, and user, and the measures discount_amount and amount_paid.",
    table_properties={"quality": "gold"},
)
def fact_sales():
    # One row per sale, read from the stream of tb_sales. The left join starts from the sales.
    # Same rules as dim_codes.
    is_file = F.col("s.source") == "FILE"
    sales = (
        spark.readStream.table("workspace.silver.tb_sales").alias("s")
        .join(
            spark.read.table("workspace.silver.tb_access").alias("a"),
            (F.col("s.source") == "API") & (F.col("a.access_id") == F.col("s.access_id")),
            "left",
        )
        .select(
            "s.sale_date",
            "s.user_uuid",
            "s.course_name",
            "s.discount_amount",
            "s.amount_paid",
            F.col("s.source").alias("user_source"),
            F.when(is_file, "Not applicable")
            .otherwise(F.coalesce("a.access_location", F.lit("Unknown")))
            .alias("access_location"),
            F.when(is_file, "Not applicable")
            .otherwise(F.coalesce("s.payment_method", F.lit("Unknown")))
            .alias("payment_method"),
            F.coalesce("s.discount_percentage", F.lit("Not applicable")).alias("discount_percentage"),
        )
        .alias("s")
    )

    # Versions of the courses, without the members. Each version is valid from its __START_AT until
    # the start of the next version of the same course.
    by_course = Window.partitionBy("course_uuid")
    course_versions = (
        spark.read.table("workspace.gold.dim_course")
        .where(F.col("sk_course") > 0)
        .select(
            "sk_course",
            "course_uuid",
            "course_name",
            F.col("__START_AT").alias("valid_from"),
            F.lead("__START_AT").over(by_course.orderBy("__START_AT")).alias("next_valid_from"),
            F.min("__START_AT").over(by_course).alias("first_valid_from"),
        )
        .alias("k")
    )

    sale_date = F.col("s.sale_date")
    in_version = (
        (F.col("k.valid_from") <= sale_date)
        & (F.col("k.next_valid_from").isNull() | (sale_date < F.col("k.next_valid_from")))
    ) | (
        # A sale before the first version of the course uses that first version.
        (sale_date < F.col("k.first_valid_from")) & (F.col("k.valid_from") == F.col("k.first_valid_from"))
    )

    # Inner joins: every sale finds its row in each dimension.
    return (
        sales
        .join(
            spark.read.table("workspace.gold.dim_date").alias("d"),
            F.col("d.full_date") == sale_date.cast("date"),
        )
        .join(
            spark.read.table("workspace.gold.dim_codes").alias("c"),
            (F.col("c.user_source") == F.col("s.user_source"))
            & (F.col("c.access_location") == F.col("s.access_location"))
            & (F.col("c.payment_method") == F.col("s.payment_method"))
            & (F.col("c.discount_percentage") == F.col("s.discount_percentage")),
        )
        .join(course_versions, (F.col("k.course_name") == F.col("s.course_name")) & in_version)
        .join(
            spark.read.table("workspace.gold.dim_user").alias("u"),
            F.col("u.user_uuid") == F.col("s.user_uuid"),
        )
        .select(
            "d.sk_date",
            "c.sk_codes",
            "k.sk_course",
            "u.sk_user",
            "s.discount_amount",
            "s.amount_paid",
        )
    )
