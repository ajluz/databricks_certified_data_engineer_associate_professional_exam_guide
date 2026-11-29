from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="tb_ip_access",
    table_properties={"quality": "bronze"},
)
def tb_ip_access():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/workspace/default/chapter_10/ip_access_data/")
        .select(
            F.current_timestamp().alias("processing_time"),
            F.col("_metadata.file_path").alias("source_file_name"),
            "*",
        )
    )
