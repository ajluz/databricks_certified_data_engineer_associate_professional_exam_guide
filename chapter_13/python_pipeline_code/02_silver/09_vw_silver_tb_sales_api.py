from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="vw_silver_tb_sales_api",
    comment="Sales from the valid API events with a payment, in the format of tb_sales.",
)
def vw_silver_tb_sales_api():
    access_timestamp = F.try_to_timestamp("access_date")
    user_name = F.col("payload.user_info.name")
    # The values used more than once (timestamp, user key, list price, discount).
    events = (
        spark.readStream.table("workspace.silver.temp_tb_api_validation")
        .where(
            ~F.col("is_invalid_record")
            & F.col("payload.payment_info").isNotNull()
            # Same rule as check_access_ip_address.
            & (F.col("ip_address").isNull() | (F.col("ip_address") != "999.999.999.999"))
            # Same rule as check_user_gender.
            & (user_name.isNull() | F.col("payload.user_info.gender").isin("M", "F"))
        )
        .select(
            "access_id",
            "payload",
            access_timestamp.alias("access_timestamp"),
            F.when(
                user_name.isNotNull(),
                F.md5(F.concat_ws("||", F.coalesce(access_timestamp.cast("string"), F.lit("")), user_name)),
            ).alias("user_uuid"),
            F.col("payload.product_info.product_name").alias("course_name"),
            F.trim(F.replace(F.col("payload.product_info.price"), F.lit("$"), F.lit("")))
            .try_cast("decimal(9,2)")
            .alias("list_price"),
            F.coalesce(F.col("payload.payment_info.discount"), F.lit(0))
            .cast("decimal(5,2)")
            .alias("discount_fraction"),
        )
        .withColumn("discount_amount", (F.col("list_price") * F.col("discount_fraction")).cast("decimal(9,2)"))
    )
    return events.select(
        F.md5(F.concat_ws("||", F.lit("API"), F.col("access_id").cast("string"))).alias("sale_uuid"),
        F.col("access_timestamp").alias("sale_date"),
        "access_id",
        "user_uuid",
        "course_name",
        F.col("payload.payment_info.payment_method").alias("payment_method"),
        F.col("payload.payment_info.installments").try_cast("int").alias("installments"),
        F.col("payload.payment_info.installment_amount").cast("decimal(9,2)").alias("installment_amount"),
        F.col("payload.payment_info.amount").cast("decimal(9,2)").alias("amount_paid"),
        F.concat((F.col("discount_fraction") * 100).cast("int"), F.lit("%")).alias("discount_percentage"),
        "discount_amount",
        F.lit("API").alias("source"),
        F.current_timestamp().alias("load_date"),
    )
