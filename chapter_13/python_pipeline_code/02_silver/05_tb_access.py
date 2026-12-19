from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="workspace.silver.tb_access",
    comment="Website accesses from the API: one record per valid access, with its location and the keys of the access, the user, and the course name.",
    table_properties={"quality": "silver"},
)
# Drop: the access is discarded, and the user and sale views drop the rest of the event.
@dp.expect_or_drop("check_access_ip_address", "ip_address IS NULL OR ip_address != '999.999.999.999'")
@dp.expect("check_access_location", "access_location != 'Unidentified'")
@dp.expect("check_access_timestamp", "access_timestamp IS NOT NULL")
@dp.expect("check_access_id", "access_id IS NOT NULL")
def tb_access():
    access_timestamp = F.try_to_timestamp("access_date")
    access_point = F.lower("access_point")
    user_name = F.col("payload.user_info.name")
    return (
        spark.readStream.table("workspace.silver.temp_tb_api_validation")
        .where(
            ~F.col("is_invalid_record")
            # Same rule as check_user_gender.
            & (user_name.isNull() | F.col("payload.user_info.gender").isin("M", "F"))
        )
        .select(
            "access_id",
            access_timestamp.alias("access_timestamp"),
            "ip_address",
            F.when(access_point.isin("iphone", "android"), "Mobile")
            .when(access_point.isin("chrome", "safari", "firefox"), "Desktop")
            .otherwise("Unidentified")
            .alias("access_location"),
            F.when(
                user_name.isNotNull(),
                F.md5(F.concat_ws("||", F.coalesce(access_timestamp.cast("string"), F.lit("")), user_name)),
            ).alias("user_uuid"),
            F.col("payload.product_info.product_name").alias("course_name"),
            F.lit("API").alias("source"),
            F.current_timestamp().alias("load_date"),
        )
    )
