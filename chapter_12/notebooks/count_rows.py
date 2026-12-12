# Databricks notebook source
# Receives the name of a table in the table_name parameter and prints its number of rows.
# Run by the count_rows_iteration task, nested in the count_rows For each task of chapter_12_job_for_each.
dbutils.widgets.text("table_name", "")
table_name = dbutils.widgets.get("table_name")

qty_rows = spark.table(f"workspace.default.{table_name}").count()
print(f"{table_name}: {qty_rows} rows")
