from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="workspace.bronze.api_data",
    comment="Website access events received from the API, exactly as they arrived.",
    table_properties={"quality": "bronze"},
)
def api_data():
    # Auto Loader: each update reads only the JSON files that arrived since the last one.
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/workspace/bronze/landing/stream/")
        .select(
            F.current_timestamp().alias("processing_time"),
            F.col("_metadata.file_path").alias("source_file_name"),
            "*",
        )
    )
