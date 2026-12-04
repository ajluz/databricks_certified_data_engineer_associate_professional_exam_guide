# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake Optimization Features – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_04 folder, written with the DataFrame and DeltaTable APIs instead of SQL.
# MAGIC Operations that have no Python API keep spark.sql, with a comment.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ### Handling Low Cardinality Filters

# COMMAND ----------

df = spark.read.load("/databricks-datasets/learning-spark-v2/people/people-10m.delta")
df.write.option("maxRecordsPerFile", 1000).saveAsTable("default.tb_people_2")

# COMMAND ----------

(
    spark.table("tb_people_2")
        .where(F.col("gender") == "F")
        .agg(F.count("*").alias("amount"))
        .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Partitioning

# COMMAND ----------

(
    df.write
      .option("maxRecordsPerFile", 1000)
      .partitionBy("gender")
      .saveAsTable("tb_people_2_partitioned")
)

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people_2_partitioned")
        .detail()
        .select("partitionColumns")
        .show(truncate=False)
)

# COMMAND ----------

(
    spark.table("tb_people_2_partitioned")
        .where(F.col("gender") == "F")
        .agg(F.count("*").alias("amount"))
        .show()
)

# COMMAND ----------

(
    spark.table("tb_people_2_partitioned")
        .where(F.col("salary").between(110000, 145000))
        .agg(F.count("*").alias("amount"))
        .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Handling Small Files Problem

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people_2")
        .history()
        .select("operationMetrics")
        .show(truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using OPTIMIZE

# COMMAND ----------

# Note: Changing target file size to aproximately 2MB only for demonstrations; in production, larger targets (e.g., 128–512 MB) usually deliver better scan performance and fewer files.
# There is no Python API to change the properties of an existing table, so this step keeps the SQL command.
spark.sql("""
    ALTER TABLE tb_people_2
    SET TBLPROPERTIES ('delta.targetFileSize' = 2097152)
""")

DeltaTable.forName(spark, "tb_people_2").optimize().executeCompaction()

(
    DeltaTable.forName(spark, "tb_people_2")
        .history()
        .where(F.col("version") == 2)
        .select(
            "operationMetrics.numRemovedFiles",
            "operationMetrics.numAddedFiles"
        )
        .show(truncate=False)
)

# COMMAND ----------

(
    spark.table("tb_people_2")
        .where(F.col("gender") == "F")
        .agg(F.count("*").alias("amount"))
        .show()
)

# COMMAND ----------

(
    spark.table("tb_people_2")
        .where(F.col("salary").between(110000, 145000))
        .agg(F.count("*").alias("amount"))
        .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Handling High Cardinality Filters by using Z-Ordering

# COMMAND ----------

DeltaTable.forName(spark, "tb_people_2").optimize().executeZOrderBy("id")

(
    DeltaTable.forName(spark, "tb_people_2")
        .history()
        .where(F.col("version") == 3)
        .select(
            "operationParameters.zOrderBy",
            "operationMetrics.numRemovedFiles",
            "operationMetrics.numAddedFiles"
        )
        .show(truncate=False)
)

# COMMAND ----------

(
    spark.table("tb_people_2")
        .where(F.col("id") == 99999)
        .select("id", "firstName", "gender", "ssn", "salary")
        .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Liquid Clustering

# COMMAND ----------

# There is no Python API to change the clustering keys of an existing table or to run OPTIMIZE FULL, so these steps keep the SQL commands.
spark.sql("""
    ALTER TABLE tb_people_2
    CLUSTER BY (gender, salary, id)
""")

spark.sql("""
    OPTIMIZE tb_people_2 FULL
""")

(
    DeltaTable.forName(spark, "tb_people_2")
        .detail()
        .select("clusteringColumns")
        .show()
)
