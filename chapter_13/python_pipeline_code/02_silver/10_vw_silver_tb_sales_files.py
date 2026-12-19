from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="vw_silver_tb_sales_files",
    comment="Corporate purchases from the files of the partner companies, in the format of tb_sales.",
)
def vw_silver_tb_sales_files():
    discount = F.coalesce("discount", F.lit("0%"))
    purchases = (
        spark.readStream.table("vw_bronze_file_data")
        .where(F.col("gender").isin("M", "F"))  # Same rule as check_user_gender.
        .select(
            "company_name",
            "employee_name",
            F.col("sale_date").try_cast("date").alias("sale_date"),
            "course",
            "discount",
            F.trim(F.replace(F.col("price"), F.lit("$"), F.lit(""))).try_cast("decimal(9,2)").alias("list_price"),
            (F.replace(discount, F.lit("%"), F.lit("")).try_cast("decimal(5,2)") / 100)
            .cast("decimal(5,2)")
            .alias("discount_fraction"),
        )
        .withColumn("discount_amount", (F.col("list_price") * F.col("discount_fraction")).cast("decimal(9,2)"))
    )
    company = F.coalesce("company_name", F.lit(""))
    employee = F.coalesce("employee_name", F.lit(""))
    return purchases.select(
        F.md5(
            F.concat_ws("||", company, employee, F.coalesce(F.col("sale_date").cast("string"), F.lit("")), F.coalesce("course", F.lit("")))
        ).alias("sale_uuid"),
        # A corporate sale has only a date: it is placed at midnight UTC.
        F.make_timestamp(
            years=F.year("sale_date"),
            months=F.month("sale_date"),
            days=F.dayofmonth("sale_date"),
            hours=F.lit(0),
            mins=F.lit(0),
            secs=F.lit(0),
            timezone=F.lit("UTC"),
        ).alias("sale_date"),
        # A corporate purchase has no website access and no payment method.
        F.lit(None).cast("bigint").alias("access_id"),
        F.md5(F.concat_ws("||", company, employee)).alias("user_uuid"),
        F.col("course").alias("course_name"),
        F.lit(None).cast("string").alias("payment_method"),
        F.lit(None).cast("int").alias("installments"),
        F.lit(None).cast("decimal(9,2)").alias("installment_amount"),
        (F.col("list_price") - F.col("discount_amount")).cast("decimal(9,2)").alias("amount_paid"),
        discount.alias("discount_percentage"),
        "discount_amount",
        F.lit("FILE").alias("source"),
        F.current_timestamp().alias("load_date"),
    )
