# Databricks notebook source
# MAGIC %md
# MAGIC # Getting Started with Delta Tables – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_04 folder, written with the DataFrame and DeltaTable APIs instead of SQL.
# MAGIC Operations that have no Python API keep spark.sql, with a comment.

# COMMAND ----------

from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC # Creating a Delta Table

# COMMAND ----------

(
    DeltaTable.create(spark)
        .tableName("tb_people")
        .addColumn("id", "INT")
        .addColumn("name", "STRING")
        .addColumn("birth", "DATE")
        .execute()
)

# COMMAND ----------

for table in spark.catalog.listTables():
    print(table.name)

# COMMAND ----------

# MAGIC %md
# MAGIC # Describing a Delta Table

# COMMAND ----------

spark.table("tb_people").printSchema()

# COMMAND ----------

DeltaTable.forName(spark, "tb_people").detail().display()

# COMMAND ----------

# MAGIC %md
# MAGIC # DML Commands on Delta Table

# COMMAND ----------

# MAGIC %md
# MAGIC ### Inserting Rows

# COMMAND ----------

(
    spark.createDataFrame(
        [(1, "Arthur", date(1990, 1, 1))],
        "id INT, name STRING, birth DATE"
    )
    .write
    .mode("append")
    .saveAsTable("tb_people")
)

# COMMAND ----------

(
    spark.createDataFrame(
        [
            (2, "Maria", date(1995, 5, 15)),
            (3, "John", date(1988, 9, 30)),
        ],
        "id INT, name STRING, birth DATE"
    )
    .write
    .mode("append")
    .saveAsTable("tb_people")
)

# COMMAND ----------

(
    spark.read
        .format("delta")
        .load("dbfs:/databricks-datasets/learning-spark-v2/people/people-10m.delta")
        .where(F.col("id") > 3)
        .select(
            F.col("id"),
            F.col("firstName").alias("name"),
            F.col("birthDate").cast("date").alias("birth")
        )
        .write
        .mode("append")
        .saveAsTable("tb_people")
)

# COMMAND ----------

spark.table("tb_people").orderBy("id").show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Updating Rows

# COMMAND ----------

DeltaTable.forName(spark, "tb_people").update(
    condition=F.col("id") == 1,
    set={"birth": F.lit(date(1991, 1, 7))}
)

# COMMAND ----------

spark.table("tb_people").where(F.col("id") == 1).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Deleting Rows

# COMMAND ----------

DeltaTable.forName(spark, "tb_people").delete(F.col("id") == 2)

# COMMAND ----------

spark.table("tb_people").where(F.col("id") == 2).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merging Rows

# COMMAND ----------

spark.table("tb_people").limit(0).write.saveAsTable("tb_people_2")

(
    spark.createDataFrame(
        [
            (1, "Arthur Luz", date(1991, 7, 1)),
            (2, "Heitor Luz", date(1985, 12, 16)),
        ],
        "id INT, name STRING, birth DATE"
    )
    .write
    .mode("append")
    .saveAsTable("tb_people_2")
)

# COMMAND ----------

(
    DeltaTable.forName(spark, "tb_people").alias("target")
        .merge(
            spark.table("tb_people_2").alias("source"),
            "target.id = source.id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
)

# COMMAND ----------

spark.table("tb_people").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Dropping a Delta Table

# COMMAND ----------

# There is no Python API to drop a table, so this step keeps the SQL command.
spark.sql("DROP TABLE tb_people_2")

# COMMAND ----------

for table in spark.catalog.listTables():
    print(table.name)
