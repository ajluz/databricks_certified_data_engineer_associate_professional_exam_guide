from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="vw_silver_tb_user_api",
    comment="Users from the valid API events, in the format of tb_user.",
)
def vw_silver_tb_user_api():
    access_timestamp = F.try_to_timestamp("access_date")
    gender = F.col("payload.user_info.gender")
    return (
        spark.readStream.table("workspace.silver.temp_tb_api_validation")
        .where(
            ~F.col("is_invalid_record")
            & F.col("payload.user_info.name").isNotNull()
            # Same rule as check_access_ip_address.
            & (F.col("ip_address").isNull() | (F.col("ip_address") != "999.999.999.999"))
        )
        .select(
            F.md5(
                F.concat_ws("||", F.coalesce(access_timestamp.cast("string"), F.lit("")), F.col("payload.user_info.name"))
            ).alias("user_uuid"),
            F.col("payload.user_info.name").alias("user_name"),
            F.col("payload.user_info.email").alias("user_email"),
            F.col("payload.user_info.age").try_cast("int").alias("user_age"),
            # An invalid gender becomes NULL, and check_user_gender in tb_user drops the user.
            F.when(gender.isin("M", "F"), gender).alias("user_gender"),
            F.col("payload.user_info.country").alias("user_country"),
            F.col("payload.user_info.profession").alias("user_profession"),
            F.lit(None).cast("string").alias("user_company"),
            F.lit("API").alias("source"),
            F.current_timestamp().alias("load_date"),
        )
    )
