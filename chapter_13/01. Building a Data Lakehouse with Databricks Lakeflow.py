# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "dbldatagen",
# ]
# ///
# MAGIC %md
# MAGIC # Chapter 13 – Building a Data Lakehouse with Databricks Lakeflow
# MAGIC
# MAGIC The Data's Light Academy case designed in Chapter 2, built end to end with academy_pipeline.
# MAGIC Create the pipeline as described in the chapter (root folder: chapter_13, source code: chapter_13/src).
# MAGIC The folders of src (01_bronze, 02_silver, 03_gold) start empty: as the chapter builds each dataset, move its
# MAGIC file from the same folder of chapter_13/code_tips to chapter_13/src.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Environment
# MAGIC The setup drops the schemas of the case, so the chapter starts from scratch, and loads the data generators.

# COMMAND ----------

# MAGIC %run "./setup/setup_chapter_13"

# COMMAND ----------

# Generate the environment for the project
create_environment()

# COMMAND ----------

# data to simulate a database CDC
generate_database_data(type_of_data="initial setup")

# data to simulate a api call on streaming
generate_api_data(number_rows=3876831, run_as_batch=True)

# data to simulate a file upload data in batch
generate_files_data(number_rows=100000)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Bronze Layer
# MAGIC Run academy_pipeline before the queries below.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Changes of the course database (CDC), exactly as they arrived.
# MAGIC SELECT * FROM workspace.bronze.course_data;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Corporate purchases from the files of the partner companies.
# MAGIC SELECT * FROM workspace.bronze.file_data;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Website access events from the API; uncomment the conditions to see the invalid records.
# MAGIC SELECT * FROM workspace.bronze.api_data
# MAGIC WHERE 1=1 
# MAGIC   -- AND (
# MAGIC   --   payload.product_info.product_name = 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'
# MAGIC   --   OR payload.payment_info.amount = 0
# MAGIC   --   OR payload.payment_info.payment_method = '-----')
# MAGIC ;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Silver Layer

# COMMAND ----------

# MAGIC %sql
# MAGIC -- API events rejected by the validation, with the rules they broke.
# MAGIC SELECT * FROM workspace.silver.tb_quarantine;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Valid website accesses.
# MAGIC SELECT * FROM workspace.silver.tb_access;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Users per source: website (API) and partner companies (FILE).
# MAGIC SELECT source, COUNT(*) AS qty_users
# MAGIC FROM workspace.silver.tb_user
# MAGIC GROUP BY source;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sales and amount paid per source.
# MAGIC SELECT
# MAGIC   source,
# MAGIC   COUNT(*) AS qty_sales,
# MAGIC   SUM(amount_paid) AS total_amount_paid
# MAGIC FROM workspace.silver.tb_sales
# MAGIC GROUP BY source;

# COMMAND ----------

# The course catalog before the price update: change records (Bronze) and current catalog (Silver).
display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.tb_course"))

# COMMAND ----------

# Delivers the price update of Building a Data Lakehouse with SQL and SDP (99.90 -> 79.90). Run academy_pipeline afterwards.
generate_database_data(type_of_data="update row")

# COMMAND ----------

# After academy_pipeline: the update record in Bronze and the new price in Silver.
display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.tb_course"))

# COMMAND ----------

# New accesses after the price update: the API reads the new price from the Silver catalog. Run academy_pipeline afterwards.
generate_api_data(number_rows=100000, run_as_batch=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating the Gold Layer

# COMMAND ----------

# The course history: change records, current catalog, and the versions in dim_course (SCD Type 2).
display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.tb_course"))
display(spark.sql("SELECT * FROM workspace.gold.dim_course"))

# COMMAND ----------

# Delivers the deletion of Book Club - Delta Lake the Definitive Guide. Run academy_pipeline afterwards.
generate_database_data(type_of_data="delete row")

# COMMAND ----------

# After academy_pipeline: the deleted course leaves Silver, and its version is closed in dim_course.
display(spark.sql("SELECT * FROM workspace.bronze.course_data"))
display(spark.sql("SELECT * FROM workspace.silver.tb_course"))
display(spark.sql("SELECT * FROM workspace.gold.dim_course"))

# COMMAND ----------

# New accesses after the deletion: the deleted course is no longer sold. Run academy_pipeline afterwards.
generate_api_data(number_rows=100000, run_as_batch=True)

# COMMAND ----------

# New accesses with the catalog as it is now: the four remaining courses at their current prices. Run academy_pipeline afterwards.
generate_api_data(number_rows=100000, run_as_batch=True)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Star schema: courses sold, amount paid, and discount in June 2024, on mobile, with a 5% discount.
# MAGIC SELECT
# MAGIC   COUNT(*) AS qty_courses_sold,
# MAGIC   SUM(f.amount_paid) AS total_amount_paid,
# MAGIC   SUM(f.discount_amount) AS total_discount
# MAGIC FROM workspace.gold.fact_sales AS f
# MAGIC JOIN workspace.gold.dim_codes AS c ON f.sk_codes = c.sk_codes
# MAGIC JOIN workspace.gold.dim_date AS d ON f.sk_date = d.sk_date
# MAGIC WHERE d.year = 2024
# MAGIC   AND d.month_name = 'June'
# MAGIC   AND c.access_location = 'Mobile'
# MAGIC   AND c.discount_percentage = '5%';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- One-big-table: accesses, users, sales, and conversion on desktop, on the weekends of June 2024.
# MAGIC SELECT
# MAGIC   SUM(qty_access) AS qty_access,
# MAGIC   SUM(qty_user) AS qty_user,
# MAGIC   SUM(qty_sold) AS qty_sold,
# MAGIC   CAST(SUM(qty_sold) / SUM(qty_access) * 100 AS INT) AS sales_percentage
# MAGIC FROM workspace.gold.obt_access
# MAGIC WHERE access_location = 'Desktop'
# MAGIC   AND month_name = 'June'
# MAGIC   AND year = 2024
# MAGIC   AND is_weekday = false;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup
# MAGIC Only when you no longer need the case: delete academy_pipeline from the Jobs & Pipelines page first, then run the cell below.

# COMMAND ----------

# Drops the schemas of the case, with their tables and the landing volume.
cleanup_chapter_13()
