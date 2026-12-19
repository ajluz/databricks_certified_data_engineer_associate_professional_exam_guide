from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="vw_silver_tb_user_files",
    comment="Users from the corporate purchases, in the format of tb_user.",
)
def vw_silver_tb_user_files():
    gender = F.col("gender")
    return spark.readStream.table("vw_bronze_file_data").select(
        # A corporate user is identified by the company and the employee name.
        F.md5(
            F.concat_ws("||", F.coalesce("company_name", F.lit("")), F.coalesce("employee_name", F.lit("")))
        ).alias("user_uuid"),
        F.col("employee_name").alias("user_name"),
        F.col("employee_email").alias("user_email"),
        F.col("age").try_cast("int").alias("user_age"),
        F.when(gender.isin("M", "F"), gender).alias("user_gender"),
        F.col("country").alias("user_country"),
        F.col("profession").alias("user_profession"),
        F.col("company_name").alias("user_company"),
        F.lit("FILE").alias("source"),
        F.current_timestamp().alias("load_date"),
    )
