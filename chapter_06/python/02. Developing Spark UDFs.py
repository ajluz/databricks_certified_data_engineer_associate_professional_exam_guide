# Databricks notebook source
# MAGIC %md
# MAGIC # Developing Spark UDFs – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_06 folder, with the function written as a Python UDF instead of a SQL function.
# MAGIC
# MAGIC Note: the SQL version creates a function that is stored in Unity Catalog and stays available in the schema. A Python UDF exists only in the current Spark session.

# COMMAND ----------

spark.catalog.setCurrentCatalog("workspace")
spark.catalog.setCurrentDatabase("default")

# COMMAND ----------

from decimal import Decimal, ROUND_HALF_UP

from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

# Creating UDF using Python
@F.udf(returnType=T.DecimalType(9, 2))
def calculate_discount(value, discount):
    if value is None or discount is None:
        return None
    return (value * (1 - discount)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

# Registering the UDF makes it available to SQL queries of the same session too
spark.udf.register("calculate_discount", calculate_discount)

print("calculate_discount exists:", spark.catalog.functionExists("calculate_discount"))

# COMMAND ----------

# Using UDF on the DataFrame API
# The columns are cast to DECIMAL(9,2), the type of the parameters of the SQL version
(
    spark.table("order_details")
        .withColumn(
            "final_price",
            calculate_discount(
                F.col("unit_price").cast("decimal(9,2)"),
                F.col("discount").cast("decimal(9,2)")
            )
        )
        .show(5, truncate=False)
)

# COMMAND ----------

# There is no Python API to drop a function, and the UDF ends with the session.
# To remove it before that, this step keeps the SQL command.
spark.sql("DROP TEMPORARY FUNCTION IF EXISTS calculate_discount")
