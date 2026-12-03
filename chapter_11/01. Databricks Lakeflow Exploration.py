# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run "./setup/setup_chapter_11"

# COMMAND ----------

generate_ip_access_files(chapter_number="11")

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

df = spark.sql("""
  DESCRIBE TABLE EXTENDED
    workspace.default.mv_products_by_level
""")

df.filter(
  df["col_name"].isin(
    "Last Refreshed",
    "Last Refresh Type",
    "Latest Refresh Status",
    "Latest Refresh",
    "Refresh Schedule",
    "Refresh Policy")
).select("col_name", "data_type").show()

# COMMAND ----------

spark.sql("REFRESH MATERIALIZED VIEW workspace.default.mv_products_by_level")

spark.sql("""
  ALTER MATERIALIZED VIEW workspace.default.mv_products_by_level
    ALTER TRIGGER ON UPDATE
""")

# COMMAND ----------

spark.sql("""
  DROP MATERIALIZED VIEW workspace.default.mv_products_by_level
""")

# COMMAND ----------

generate_ip_access_files(chapter_number="11", folder="ip_access_app", deliveries=5)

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
	FROM event_log('<pipeline-id>')
	ORDER BY timestamp DESC
  LIMIT 5
""").show()

# COMMAND ----------

spark.sql("""
  SELECT *
  FROM workspace.default.tb_designer_silver_products
""").show()

# COMMAND ----------

spark.sql("""
  SELECT
    product_name,
    base_price,
    valid_from,
    valid_to,
    is_current,
    is_deleted
  FROM workspace.default.tb_designer_gold_products
""").show()