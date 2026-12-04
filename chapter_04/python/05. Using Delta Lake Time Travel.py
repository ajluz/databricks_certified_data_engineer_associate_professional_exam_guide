# Databricks notebook source
# MAGIC %md
# MAGIC # Using Delta Lake Time Travel – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_04 folder, written with the DataFrame and DeltaTable APIs instead of SQL.

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

spark.table("tb_people").show(truncate=False)

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people")
        .history()
        .select("version", "timestamp", "userId", "operation")
).show(13)

# COMMAND ----------

spark.read.option("versionAsOf", 10).table("tb_people").show()

# COMMAND ----------

DeltaTable.forName(spark, "tb_people").restoreToVersion(10)

spark.table("tb_people").show()

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people")
        .history()
        .select("version", "timestamp", "userId", "operation")
).show(1)
