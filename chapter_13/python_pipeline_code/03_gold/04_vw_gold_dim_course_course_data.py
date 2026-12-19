from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="vw_gold_dim_course_course_data",
    comment="Course catalog changes with the surrogate key of each version, in the format of the AUTO CDC flow of dim_course.",
)
def vw_gold_dim_course_course_data():
    return spark.readStream.table("vw_bronze_tb_course").select(
        # One key per version: hash of the course and the moment the version starts.
        F.xxhash64("course_uuid", "change_timestamp").bitwiseAND(9223372036854775807).alias("sk_course"),
        "course_uuid",
        "course_name",
        "course_level",
        "course_value",
        "load_date",
        "change_type",
        "change_timestamp",
    )
