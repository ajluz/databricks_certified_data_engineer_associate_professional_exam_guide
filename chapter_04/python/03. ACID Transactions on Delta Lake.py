# Databricks notebook source
# MAGIC %md
# MAGIC # ACID Transactions on Delta Lake – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_04 folder, written with the DataFrame and DeltaTable APIs instead of SQL.

# COMMAND ----------

import threading
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC # Tracking Changes in a Delta Table

# COMMAND ----------

DeltaTable.forName(spark, "tb_people").history().display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Concurrent Operations on Delta Tables

# COMMAND ----------

# MAGIC %md
# MAGIC ### Multiple Concurrent INSERTs

# COMMAND ----------

def execute_parallel_operations(operations):
    def execute_operation(description, operation):
        print(f"executing: [{description}] ...")
        operation()
        print(f"operation: [{description}] has finished!")

    threads = []
    for description, operation in operations:
        thread = threading.Thread(target=execute_operation, args=(description, operation))
        thread.start()
        threads.append(thread)

    for thread in threads:
        thread.join()


def insert_person(id, name, birth, gender, ssn):
    (
        spark.createDataFrame(
            [(id, name, birth, gender, ssn)],
            "id INT, name STRING, birth DATE, gender STRING, ssn STRING"
        )
        .write
        .mode("append")
        .saveAsTable("tb_people")
    )


def update_people(condition, set):
    DeltaTable.forName(spark, "tb_people").update(condition=condition, set=set)

# COMMAND ----------

multiple_inserts = [
    ("insert id 7", lambda: insert_person(7, "Mary", date(1999, 1, 1), "female", "987-11-34")),
    ("insert id 8", lambda: insert_person(8, "John", date(1999, 12, 1), "male", "987-65-43")),
]

execute_parallel_operations(multiple_inserts)

# COMMAND ----------

spark.table("tb_people").where(F.col("id").isin(7, 8)).show()

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people")
        .history(2)
        .select("version", "operation", "operationMetrics")
        .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Concurrent INSERTs and UPDATEs

# COMMAND ----------

insert_and_update = [
    ("insert id 9", lambda: insert_person(9, "Dexter Morgan", date(1971, 2, 1), "male", "222-33-34")),
    ("update id 7", lambda: update_people(F.col("id") == 7, {"name": F.lit("Mary Jones")})),
]

execute_parallel_operations(insert_and_update)

# COMMAND ----------

spark.table("tb_people").where(F.col("id").isin(7, 9)).show()

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people")
        .history(2)
        .select("version", "operation", "operationMetrics")
        .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Multiple Concurrent Changes

# COMMAND ----------

multiple_updates = [
    ("update id 3", lambda: update_people(
        F.col("id") == 3,
        {"birth": F.lit(date(1982, 1, 5)), "gender": F.lit("male")}
    )),
    ("update id 2", lambda: update_people(F.col("id") == 2, {"gender": F.lit("male")})),
]

execute_parallel_operations(multiple_updates)

# COMMAND ----------

spark.table("tb_people").where(F.col("id").isin(2, 3)).show()

# COMMAND ----------

multiple_updates_same_row = [
    ("update ssn of id 1", lambda: update_people(F.col("id") == 1, {"ssn": F.lit("010-24-999")})),
    ("update gender of id 1", lambda: update_people(F.col("id") == 1, {"gender": F.lit("male")})),
]

execute_parallel_operations(multiple_updates_same_row)
