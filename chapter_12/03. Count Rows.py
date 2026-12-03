# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("table_name", "")
table_name = dbutils.widgets.get("table_name")
qty_rows = spark.table(f"workspace.default.{table_name}").count()
print(f"{table_name}: {qty_rows} rows")
