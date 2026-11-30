# from pyspark import pipelines as dp
# from pyspark.sql import functions as F
#
#
# @dp.table(
#     name="tb_ip_access_fail",
#     table_properties={"quality": "silver"},
# )
# @dp.expect_or_fail("known_access_point", "access_point != 'unknown'")
# def tb_ip_access_fail():
#     return (
#         spark.readStream.table("tb_ip_access_validation")
#         .where(F.col("is_invalid") == False)
#         .drop("is_invalid")
#     )
