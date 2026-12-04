# Databricks notebook source
# MAGIC %run "../setup/setup_chapter_05"

# COMMAND ----------

generate_and_write_to_volume(chapter_number="05")

# COMMAND ----------

# MAGIC %md
# MAGIC # Reading and Writing Data Using Spark – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_05 folder, written with the DataFrame and DeltaTable APIs instead of SQL.
# MAGIC Operations that have no Python API keep spark.sql, with a comment.

# COMMAND ----------

from decimal import Decimal

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading Data Files

# COMMAND ----------

# MAGIC %md
# MAGIC #### Reading Json Files

# COMMAND ----------

# Reading JSON files
spark.read.json("/Volumes/workspace/default/chapter_05/users/json/").show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Reading Csv Files

# COMMAND ----------

# Reading CSV files without options
spark.read.csv("/Volumes/workspace/default/chapter_05/products/csv/").show(truncate=False)

# COMMAND ----------

# Reading CSV files with options
products_csv_df = (
    spark.read
        .option("header", "true")
        .option("sep", ",")
        .csv("/Volumes/workspace/default/chapter_05/products/csv/")
)

products_csv_df.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Reading Other File Types

# COMMAND ----------

print("Reading PARQUET files:")
spark.read.parquet("/Volumes/workspace/default/chapter_05/orders/parquet/").show(2)

print("\nReading ORC files:")
spark.read.orc("/Volumes/workspace/default/chapter_05/orders/orc/").show(2)

print("\nReading AVRO files:")
spark.read.format("avro").load("/Volumes/workspace/default/chapter_05/orders/avro/").show(2)

# COMMAND ----------

# Reading text log files
spark.read.text("/Volumes/workspace/default/chapter_05/log/text/").show(5, truncate=False)

# COMMAND ----------

# Discovering schema for csv files using text file format
spark.read.text("/Volumes/workspace/default/chapter_05/products/csv/").show(truncate=False)

# COMMAND ----------

# Reading Binary file format
(
    spark.read
        .format("binaryFile")
        .load("/Volumes/workspace/default/chapter_05/binary/db_diagram.png")
        .show()
)

# COMMAND ----------

# Reading database Data using JDBC
# products_jdbc_df = (
#     spark.read
#         .format("jdbc")
#         .option("url", "jdbc:postgresql://hostname:5432/database")
#         .option("dbtable", "products")
#         .option("user", "username")
#         .option("password", "password")
#         .load()
# )

# products_jdbc_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing to a Table

# COMMAND ----------

# MAGIC %md
# MAGIC #### Writing to a Delta Table

# COMMAND ----------

spark.catalog.setCurrentCatalog("workspace")
spark.catalog.setCurrentDatabase("default")

# COMMAND ----------

# Create table from a DataFrame (the "ignore" mode does nothing when the table already exists, like IF NOT EXISTS)
(
    spark.read
        .parquet("/Volumes/workspace/default/chapter_05/order_details/parquet/")
        .write
        .format("delta")
        .mode("ignore")
        .saveAsTable("order_details")
)

spark.table("order_details").show(5, truncate=False)

# COMMAND ----------

# Delta is the default option for creating on Databricks
(
    spark.read
        .json("/Volumes/workspace/default/chapter_05/users/json/")
        .write
        # .format("delta")
        .mode("ignore")
        .saveAsTable("users")
)

spark.table("users").show(5, truncate=False)

DeltaTable.forName(spark, "users").detail().select("format").show()

# COMMAND ----------

# Create a table from a CSV file
orders_csv_df = (
    spark.read
        .option("header", "true")
        .option("sep", ",")
        .csv("/Volumes/workspace/default/chapter_05/orders/csv/")
)

orders_csv_df.write.mode("ignore").saveAsTable("orders")

spark.table("orders").show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Writing to a Iceberg Table

# COMMAND ----------

# Creating Iceberg Table
(
    spark.read
        .format("avro")
        .load("/Volumes/workspace/default/chapter_05/products/avro/")
        .write
        .format("iceberg")
        .mode("ignore")
        .saveAsTable("products")
)

spark.table("products").show(5, truncate=False)

# The DeltaTable API works only on Delta tables, so the detail of the Iceberg table keeps the SQL command.
spark.sql("DESCRIBE DETAIL products").select("format").show()

# COMMAND ----------

# Inserting data to a Iceberg table using the DataFrame API
(
    spark.createDataFrame(
        [(6, "Book Club - Databricks Certified Data Engineer - Associate & Professional Exam Guide", Decimal("297.90"), "intermediate")],
        "product_id BIGINT, product_name STRING, base_price DECIMAL(10,2), level STRING"
    )
    .writeTo("products")
    .append()
)

spark.table("products").agg(F.count("*").alias("rows_qty")).show(truncate=False)

spark.table("products").where(F.col("product_id") == 6).show()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Overwriting Data within a Table

# COMMAND ----------

# overwriting data using insertInto with overwrite (the same as INSERT OVERWRITE)
(
    spark.read
        .format("avro")
        .load("/Volumes/workspace/default/chapter_05/products/avro/")
        .write
        .insertInto("products", overwrite=True)
)

spark.table("products").agg(F.count("*").alias("rows_qty")).show(truncate=False)

# The DeltaTable API works only on Delta tables, so the history of the Iceberg table keeps the SQL command.
spark.sql("DESCRIBE HISTORY products") \
     .select("version", "operation", "operationParameters.mode") \
     .show(truncate=False)

# COMMAND ----------

# overwriting data using createOrReplace (the same as CREATE OR REPLACE TABLE)
(
    spark.read
        .format("avro")
        .load("/Volumes/workspace/default/chapter_05/products/avro/")
        .writeTo("products")
        .using("iceberg")
        .createOrReplace()
)

spark.sql("DESCRIBE HISTORY products") \
     .select("version", "operation", "operationParameters.mode") \
     .show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Understanding External Tables

# COMMAND ----------

# Creating External Table
# This command will not work as-is on Databricks free edition
(
    spark.read
        .parquet("/Volumes/workspace/default/chapter_05/users/parquet/")
        .write
        .option("path", "external/location/path/users")  # replace it for the external path
        .mode("ignore")
        .saveAsTable("users_external")
)

spark.table("users_external").show(5, truncate=False)

# COMMAND ----------

# Describing External Table
# This command will not work as-is on Databricks free edition
print("Type:", spark.catalog.getTable("users_external").tableType)

DeltaTable.forName(spark, "users_external").detail().select("location").show(truncate=False)

# COMMAND ----------

# After execute a DROP command for a External Table the files will keep on Storage Location
# This command will not work as-is on Databricks free edition
# There is no Python API to drop a table, so this step keeps the SQL command.
spark.sql("DROP TABLE IF EXISTS users_external")

display(
    dbutils.fs.ls("external/location/path/users")
)

# COMMAND ----------

# This command will not work as-is on Databricks free edition
dbutils.fs.rm("external/location/path/users", True)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Converting External to Managed Tables

# COMMAND ----------

# Creating a new external table to show case the ALTER TABLE ... SET MANAGED statement
# This command will not work as-is on Databricks free edition
(
    spark.read
        .parquet("/Volumes/workspace/default/chapter_05/products/parquet/")
        .write
        .option("path", "external/location/path/products_example")
        .mode("ignore")
        .saveAsTable("products_example")
)

spark.table("products_example").show(5, truncate=False)

# COMMAND ----------

# Just on serverless or all purpose 17.0+
# This command will not work as-is on Databricks free edition
# There is no Python API to convert an external table to a managed table, so this step keeps the SQL command.
spark.sql("ALTER TABLE products_example SET MANAGED")

# COMMAND ----------

# This command will not work as-is on Databricks free edition
print("Type:", spark.catalog.getTable("products_example").tableType)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Cloning Tables Using CLONE Statement

# COMMAND ----------

# Creating a new table by using a deep clone
if not spark.catalog.tableExists("deep_clone_users"):
    DeltaTable.forName(spark, "users").clone("deep_clone_users", isShallow=False)

# spark.table("deep_clone_users").show(5, truncate=False)

# COMMAND ----------

# Creating a new table by using a shallow clone
if not spark.catalog.tableExists("shallow_clone_users"):
    DeltaTable.forName(spark, "users").clone("shallow_clone_users", isShallow=True)

# spark.table("shallow_clone_users").show(5, truncate=False)

# COMMAND ----------

DeltaTable.forName(spark, "shallow_clone_users").update(
    condition=F.col("user_id") == 4,
    set={"profession": F.lit("Data Engineer")}
)

print("Result for users table:")
spark.table("users").where(F.col("user_id") == 4).show(truncate=False)

print("\nResult for shallow_clone_users table:")
spark.table("shallow_clone_users").where(F.col("user_id") == 4).show(truncate=False)

# COMMAND ----------

DeltaTable.forName(spark, "users").update(
    condition=F.col("user_id") == 7,
    set={"profession": F.lit("Developer")}
)

print("Result for users table:")
spark.table("users").where(F.col("user_id") == 7).show(truncate=False)

print("\nResult for shallow_clone_users table:")
spark.table("shallow_clone_users").where(F.col("user_id") == 7).show(truncate=False)

# COMMAND ----------

drop_cloned_tables()
