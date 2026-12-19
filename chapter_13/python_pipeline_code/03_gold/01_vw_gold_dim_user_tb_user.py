from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="vw_gold_dim_user_tb_user",
    comment="Users of silver.tb_user with the surrogate key computed, in the format of the AUTO CDC flow of dim_user.",
)
def vw_gold_dim_user_tb_user():
    return spark.readStream.table("workspace.silver.tb_user").select(
        # Surrogate key: hash of the natural key with the sign bit cleared; negative keys are the members.
        F.xxhash64("user_uuid").bitwiseAND(9223372036854775807).alias("sk_user"),
        "user_uuid",
        "user_name",
        "user_email",
        "user_age",
        "user_gender",
        "user_country",
        "user_profession",
        "user_company",
        "source",
        F.current_timestamp().alias("load_date"),
        # Orders the changes of the same user (sequence_by).
        F.col("load_date").alias("silver_load_date"),
    )
