# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Chapter 13 – Building a Data Lakehouse with Databricks Lakeflow
# MAGIC
# MAGIC The Data's Light Academy case designed in Chapter 2, built end to end with academy_pipeline.
# MAGIC Create the pipeline as described in the chapter (root folder: chapter_13, source code: chapter_13/src).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Environment

# COMMAND ----------

# MAGIC %run "./setup/setup_chapter_13"

# COMMAND ----------

generate_database_data(type_of_data="initial setup")
generate_files_data(number_rows=100000)
generate_api_data(number_rows=3876831, run_as_batch=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Bronze Layer
# MAGIC Run academy_pipeline before the queries below.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.bronze.course_data;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.bronze.file_data;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.bronze.api_data;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.bronze.api_data
# MAGIC WHERE payload.product_info.product_name = 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'
# MAGIC   OR payload.payment_info.amount = '0.00'
# MAGIC   OR payload.payment_info.payment_method = '-----';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Silver Layer

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.silver.quarantine_tb;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.silver.access_tb;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT source, COUNT(*) AS qty_users
# MAGIC FROM workspace.silver.user_tb
# MAGIC GROUP BY source;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   source,
# MAGIC   COUNT(*) AS qty_sales,
# MAGIC   SUM(amount_paid) AS total_amount_paid
# MAGIC FROM workspace.silver.sales_tb
# MAGIC GROUP BY source;

# COMMAND ----------

display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.course_tb"))

# COMMAND ----------

# Delivers the update of the price of the first course. Run academy_pipeline afterwards.
generate_database_data(type_of_data="update row")

# COMMAND ----------

display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.course_tb"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Gold Layer

# COMMAND ----------

display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.course_tb"))
display(spark.sql("SELECT * FROM workspace.gold.dim_course"))

# COMMAND ----------

# Delivers the delete of the first course. Run academy_pipeline afterwards.
generate_database_data(type_of_data="delete row")

# COMMAND ----------

display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.course_tb"))
display(spark.sql("SELECT * FROM workspace.gold.dim_course"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS qty_courses_sold,
# MAGIC   SUM(f.amount_paid) AS total_amount_paid,
# MAGIC   SUM(f.discount_amount) AS total_discount
# MAGIC FROM workspace.gold.fact_sales AS f
# MAGIC JOIN workspace.gold.dim_codes AS c ON f.codes_uuid = c.codes_uuid
# MAGIC JOIN workspace.gold.dim_date AS d ON f.sk_date = d.sk_date
# MAGIC WHERE d.year = 2024
# MAGIC   AND d.month_name = 'June'
# MAGIC   AND c.access_location = 'Mobile'
# MAGIC   AND c.discount_percentage = '5%';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   SUM(qty_access) AS qty_access,
# MAGIC   SUM(qty_user) AS qty_user,
# MAGIC   SUM(qty_sold) AS qty_sold,
# MAGIC   CAST(SUM(qty_sold) / SUM(qty_access) * 100 AS INT) AS sales_percentage
# MAGIC FROM workspace.gold.access_obt
# MAGIC WHERE access_location = 'Desktop'
# MAGIC   AND month_name = 'June'
# MAGIC   AND year = 2024
# MAGIC   AND is_weekday = false;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup
# MAGIC Only when you no longer need the case: delete academy_pipeline from the Jobs & Pipelines page first, then uncomment and run the cell below.

# COMMAND ----------

# cleanup_chapter_13()
