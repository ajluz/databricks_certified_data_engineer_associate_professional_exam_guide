from pyspark import pipelines as dp
from pyspark.sql import functions as F


# The course changes with their types, read by tb_course (SCD Type 1) and dim_course (SCD Type 2).
@dp.temporary_view(
    name="vw_bronze_tb_course",
    comment="Course catalog changes from bronze, without source_file_name and _rescued_data, with the price in DECIMAL, the change timestamp in TIMESTAMP, source, and load_date.",
)
def vw_bronze_tb_course():
    course_data = spark.readStream.table("workspace.bronze.course_data")
    replaced = ["source_file_name", "_rescued_data", "course_value", "change_timestamp"]
    return course_data.select(
        *[column for column in course_data.columns if column not in replaced],
        F.col("course_value").cast("decimal(9,2)").alias("course_value"),
        F.col("change_timestamp").cast("timestamp").alias("change_timestamp"),
        F.lit("DATABASE").alias("source"),
        F.current_timestamp().alias("load_date"),
    )
