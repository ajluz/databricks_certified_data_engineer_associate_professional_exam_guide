from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="workspace.bronze.course_data",
    comment="Changes to the course catalog (insert, update, delete), exactly as they arrived.",
    table_properties={"quality": "bronze"},
)
def course_data():
    # Auto Loader: each update reads only the change files of the course database that arrived since the last one.
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("sep", ",")
        .load("/Volumes/workspace/bronze/landing/database/")
        .select(
            F.current_timestamp().alias("processing_time"),
            F.col("_metadata.file_path").alias("source_file_name"),
            "*",
        )
    )
