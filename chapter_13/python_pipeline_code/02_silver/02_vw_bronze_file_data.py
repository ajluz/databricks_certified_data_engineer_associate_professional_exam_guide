from pyspark import pipelines as dp


# Temporary view: exists only inside the pipeline and is not published to the catalog.
@dp.temporary_view(
    name="vw_bronze_file_data",
    comment="Corporate purchases from bronze, without source_file_name and _rescued_data.",
)
def vw_bronze_file_data():
    return (
        spark.readStream.table("workspace.bronze.file_data")
        .drop("source_file_name", "_rescued_data")
    )
