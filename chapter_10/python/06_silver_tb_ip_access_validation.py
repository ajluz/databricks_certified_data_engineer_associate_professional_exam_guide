from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="tb_ip_access_validation",
    table_properties={"quality": "silver"},
)
@dp.expect("valid_ip_address", "ip_address != '999.999.999.999'")
def tb_ip_access_validation():
    return spark.readStream.table("tb_ip_access").withColumn(
        "is_invalid",
        F.when(F.col("ip_address") == "999.999.999.999", True).otherwise(False),
    )
