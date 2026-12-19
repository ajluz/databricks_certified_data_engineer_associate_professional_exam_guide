from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="workspace.bronze.file_data",
    comment="Corporate purchases sent by partner companies, exactly as they arrived.",
    table_properties={"quality": "bronze"},
)
def file_data():
    # Auto Loader: each update reads only the CSV files that arrived since the last one.
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("sep", ",")
        .load("/Volumes/workspace/bronze/landing/files/")
        .select(
            F.current_timestamp().alias("processing_time"),
            F.col("_metadata.file_path").alias("source_file_name"),
            "*",
        )
    )
