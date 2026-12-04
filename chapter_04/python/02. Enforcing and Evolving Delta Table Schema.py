# Databricks notebook source
# MAGIC %md
# MAGIC # Enforcing and Evolving Delta Table Schema – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_04 folder, written with the DataFrame API instead of SQL.
# MAGIC Operations that have no Python API keep spark.sql, with a comment.

# COMMAND ----------

from datetime import date

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Enforcement

# COMMAND ----------

spark.table("tb_people").printSchema()
spark.table("tb_people").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trying to Add rows with missing columns

# COMMAND ----------

df_without_one_col = spark.createDataFrame(
    [(3, "Ulisses Luz")],
    "id INT, name STRING"
)
df_without_one_col.printSchema()
df_without_one_col.show()

# COMMAND ----------

(
    df_without_one_col.write
        .mode("append")
        .saveAsTable("tb_people")
)

# COMMAND ----------

spark.table("tb_people").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trying to add rows with more columns

# COMMAND ----------

df_with_new_col = spark.createDataFrame(
    [(4, "Nicole Gode", date(1997, 11, 13), "female")],
    "id INT, name STRING, birth DATE, gender STRING"
)
df_with_new_col.printSchema()
df_with_new_col.show()

# COMMAND ----------

(
    df_with_new_col.write
        .mode("append")
        .saveAsTable("tb_people")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trying to add rows with different Data Type

# COMMAND ----------

df_with_diff_schema_col = spark.createDataFrame(
    [(4, "Humberto Luz", "1959-11-03")],
    "id INT, name STRING, birth STRING"
)
df_with_diff_schema_col.printSchema()
df_with_diff_schema_col.show()

# COMMAND ----------

(
    df_with_diff_schema_col.write
        .mode("append")
        .saveAsTable("tb_people")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trying to add rows with uppercase Column Name

# COMMAND ----------

df_with_uppercase_col = spark.createDataFrame(
    [(4, "John Smith", date(1985, 8, 23))],
    "ID INT, NAME STRING, BIRTH DATE"
)
df_with_uppercase_col.printSchema()
df_with_uppercase_col.show()

# COMMAND ----------

(
    df_with_uppercase_col.write
        .mode("append")
        .saveAsTable("tb_people")
)

spark.table("tb_people").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Evolution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using Alter Table to Evolve Schema

# COMMAND ----------

# There is no Python API to add a column to an existing table, so this step keeps the SQL command.
spark.sql("""
    ALTER TABLE tb_people
      ADD COLUMNS (gender STRING)
""")

# COMMAND ----------

df_with_new_col = spark.createDataFrame(
    [(5, "Nicole Gode", date(1997, 11, 13), "female")],
    "id INT, name STRING, birth DATE, gender STRING"
)

(
    df_with_new_col.write
        .mode("append")
        .saveAsTable("tb_people")
)

spark.table("tb_people").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using MergeSchema Option to Evolve Schema

# COMMAND ----------

df_with_new_col_2 = spark.createDataFrame(
    [(6, "Valentina Gode", date(2016, 3, 7), "female", "123-45-67")],
    "id INT, name STRING, birth DATE, gender STRING, ssn STRING"
)
df_with_new_col_2.printSchema()
df_with_new_col_2.show()

# COMMAND ----------

(
    df_with_new_col_2.write
        .option("mergeSchema", "true")
        .mode("append")
        .saveAsTable("tb_people")
)

spark.table("tb_people").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### mergeSchema Option and Data Types Changes

# COMMAND ----------

df_with_diff_schema_col = spark.createDataFrame(
    [(7, "Joselia Dantas", "1962-05-18")],
    "id INT, name STRING, birth STRING"
)
df_with_diff_schema_col.printSchema()
df_with_diff_schema_col.show()

(
    df_with_diff_schema_col.write
        .option("mergeSchema", "true")
        .mode("append")
        .saveAsTable("tb_people")
)
