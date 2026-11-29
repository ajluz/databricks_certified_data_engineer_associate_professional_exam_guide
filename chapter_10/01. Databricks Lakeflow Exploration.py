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

# COMMAND ----------

generate_ip_access_files(chapter_number="10", folder="ip_access_app", deliveries=5)

# COMMAND ----------

spark.sql("""
  SELECT origin, COUNT(*) AS qty_access
  FROM tb_ip_access_all
  GROUP BY origin
""").show()

# COMMAND ----------

spark.sql("""
  SELECT product_name, level, base_price
  FROM tb_silver_products
  ORDER BY product_name
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
  SELECT product_name, base_price, __START_AT, __END_AT
  FROM tb_gold_products
  ORDER BY product_name, __START_AT
	""").show()

# COMMAND ----------

# DBTITLE 1,Untitled
spark.sql("""
SELECT
  regexp_extract(row_expectations.dataset, '\\.([^\\.]+)$', 1) AS dataset,
  row_expectations.name AS expectation,
  row_expectations.passed_records AS passing_records,
  row_expectations.failed_records AS failing_records
FROM (
  SELECT
    explode(
      from_json(
        details:flow_progress.data_quality.expectations,
        'ARRAY<STRUCT<name STRING, dataset STRING, passed_records BIGINT, failed_records BIGINT>>'
      )
    ) AS row_expectations
  FROM event_log('<pipeline-id>')
  -- FROM event_log('17296b37-7e09-4d42-9b70-a14fa0ab6df3')
  WHERE event_type = 'flow_progress'
    AND details:flow_progress.data_quality.expectations IS NOT NULL
)
	""").show()

# COMMAND ----------

spark.sql("""
  SELECT 'valid' AS rows, COUNT(*) AS qty
  FROM mv_ip_access_valid
  UNION ALL
  SELECT 'invalid' AS rows, COUNT(*) AS qty
  FROM mv_ip_access_invalid
""").show()

# COMMAND ----------

spark.sql("""
  SELECT timestamp, event_type, message
	-- FROM event_log('<pipeline-id>')
  FROM event_log('17296b37-7e09-4d42-9b70-a14fa0ab6df3')
	ORDER BY timestamp DESC
  LIMIT 5
""").show()