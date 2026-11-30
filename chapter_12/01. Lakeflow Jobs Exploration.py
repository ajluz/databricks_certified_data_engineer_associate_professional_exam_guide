# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run "../chapter_11/setup/setup_chapter_11"

# COMMAND ----------

deliver_ip_access_files(chapter_number="11", folder="ip_access_app")

# COMMAND ----------

cleanup_chapter_11()
