# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run "./setup/setup_chapter_10"

# COMMAND ----------

generate_ip_access_files(chapter_number="10")

# COMMAND ----------

spark.sql("""
  SELECT access_point, COUNT(*) AS qty_access
  FROM tb_ip_access
  GROUP BY access_point
  ORDER BY qty_access DESC
""").show()

# COMMAND ----------

spark.sql("""
  SELECT * FROM mv_access_by_point
  ORDER BY qty_access DESC
""").show()