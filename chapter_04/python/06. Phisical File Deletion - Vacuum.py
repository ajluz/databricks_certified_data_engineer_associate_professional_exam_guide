# Databricks notebook source
# MAGIC %md
# MAGIC # Physical File Deletion with VACUUM – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_04 folder, written with the DataFrame and DeltaTable APIs instead of SQL.
# MAGIC Operations that have no Python API keep spark.sql, with a comment.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using VACUUM

# COMMAND ----------

# There is no Python API to change the properties of an existing table, so this step keeps the SQL command.
spark.sql("""
    ALTER TABLE tb_people
        SET TBLPROPERTIES (
            delta.deletedFileRetentionDuration = 'interval 0 days'
        )
""")

# COMMAND ----------

# The vacuum method of the DeltaTable API has no dry-run option, so this step keeps the SQL command.
print(
    "Number of files that will be removed from Storage:",
    len(spark.sql("VACUUM tb_people RETAIN 0 HOURS DRY RUN").collect())
)

# COMMAND ----------

DeltaTable.forName(spark, "tb_people").vacuum(0)

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people")
        .history()
        .select("version", "operation", "operationMetrics")
        .where(F.col("operation").contains("VACUUM"))
).show(truncate=False)

# COMMAND ----------

spark.read.option("versionAsOf", 1).table("tb_people").show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Run next cells to cleanup env

# COMMAND ----------

# MAGIC %run "../setup/setup_chapter_04"

# COMMAND ----------

cleanup()
