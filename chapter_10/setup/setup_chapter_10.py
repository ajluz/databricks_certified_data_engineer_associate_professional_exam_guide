# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Cell 1
# MAGIC %sql 
# MAGIC CREATE TABLE IF NOT EXISTS workspace.default.tb_products
# MAGIC AS
# MAGIC WITH tb_products_values AS (
# MAGIC     SELECT * FROM VALUES
# MAGIC         -- product_uuid, product_name, level, base_price, SysStartTime, SysEndTime,
# MAGIC         -- __START_AT (internal value, cdc timestamp, SysStartTime),
# MAGIC         -- __END_AT   (internal value, cdc timestamp, SysStartTime)
# MAGIC         ('103ca5e0132cde4675f7a3df412f7f6a', 'Data Heroes Mentorship Program', 'advanced', 997.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('106070d4fc72670bf38e3df6db376b3a', 'Mastering SQL on Databricks', 'intermediate', 247.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('ebb32f8503e8c1c9307a85538c7a193e', 'Book Club - Spark the Definitive Guide', 'advanced', 297.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('029100343db8f4447c8a9fdfc68b8298', 'Building a Data Lakehouse with SQL and SDP', 'beginner', 79.90,
# MAGIC             '2026-11-27 20:11:32.511863', '9999-12-31 23:59:59.999999',
# MAGIC             '00000000000000000008', '2026-11-27 20:11:32.510', '2026-11-27 20:11:32.511863',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('029100343db8f4447c8a9fdfc68b8298', 'Building a Data Lakehouse with SQL and SDP', 'beginner', 99.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             '00000000000000000008', '2026-11-27 20:11:32.510', '2026-11-27 20:11:32.511863'),
# MAGIC         ('65fb2636ac2327050fba548d543e03b0', 'Book Club - Delta Lake the Definitive Guide', 'advanced', 297.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             '00000000000000000009', '2026-11-27 20:11:32.517', NULL)
# MAGIC     AS t(
# MAGIC         product_uuid, product_name, level, base_price, sys_start_time, sys_end_time,
# MAGIC         start_internal_value, start_cdc_timestamp, start_sys_start_time,
# MAGIC         end_internal_value, end_cdc_timestamp, end_sys_start_time
# MAGIC     )
# MAGIC ), tb_products AS (
# MAGIC     SELECT
# MAGIC         product_uuid,
# MAGIC         product_name,
# MAGIC         level,
# MAGIC         CAST(base_price AS DECIMAL(10, 2)) AS base_price,
# MAGIC         CAST(sys_start_time AS TIMESTAMP) AS SysStartTime,
# MAGIC         CAST(sys_end_time AS TIMESTAMP) AS SysEndTime,
# MAGIC         named_struct(
# MAGIC             '__cdc_internal_value', start_internal_value,
# MAGIC             '__cdc_timestamp_value', CAST(start_cdc_timestamp AS TIMESTAMP),
# MAGIC             'SysStartTime', CAST(start_sys_start_time AS TIMESTAMP)
# MAGIC         ) AS __START_AT,
# MAGIC         CASE
# MAGIC             WHEN end_internal_value IS NULL THEN NULL
# MAGIC             ELSE named_struct(
# MAGIC                 '__cdc_internal_value', end_internal_value,
# MAGIC                 '__cdc_timestamp_value', CAST(end_cdc_timestamp AS TIMESTAMP),
# MAGIC                 'SysStartTime', CAST(end_sys_start_time AS TIMESTAMP)
# MAGIC             )
# MAGIC         END AS __END_AT
# MAGIC     FROM tb_products_values
# MAGIC )
# MAGIC SELECT * FROM tb_products;