from pyspark import pipelines as dp
from pyspark.sql import functions as F


dp.create_streaming_table(
    name="tb_ip_access_all",
    schema="""
        processing_time TIMESTAMP,
        source_file_name STRING,
        access_date STRING,
        ip_address STRING,
        access_point STRING,
        origin STRING
    """,
    table_properties={"quality": "bronze"},
)


def read_ip_access(path: str, origin: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(path)
        .select(
            F.current_timestamp().alias("processing_time"),
            F.col("_metadata.file_path").alias("source_file_name"),
            "access_date",
            "ip_address",
            "access_point",
            F.lit(origin).alias("origin"),
        )
    )


@dp.append_flow(target="tb_ip_access_all", name="ip_access_web_flow")
def ip_access_web_flow():
    return read_ip_access("/Volumes/workspace/default/chapter_11/ip_access_data/", "WEB")


@dp.append_flow(target="tb_ip_access_all", name="ip_access_app_flow")
def ip_access_app_flow():
    return read_ip_access("/Volumes/workspace/default/chapter_11/ip_access_app/", "APP")
