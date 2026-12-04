# Databricks notebook source
# MAGIC %md
# MAGIC # Core Data Transformations with the DataFrame API – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_05 folder, written with the DataFrame API instead of Spark SQL.

# COMMAND ----------

# MAGIC %run "../setup/setup_chapter_05"

# COMMAND ----------

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ### Performing Joins Between Tables

# COMMAND ----------

spark.catalog.setCurrentCatalog("workspace")
spark.catalog.setCurrentDatabase("default")

# COMMAND ----------

create_join_example_tables()

# COMMAND ----------

print("Result from orders_example table:")
spark.table("orders_example").show(truncate=False)

print("\nResult from users_example table:")
spark.table("users_example").show(truncate=False)

# COMMAND ----------

users_example = spark.table("users_example").alias("u")
orders_example = spark.table("orders_example").alias("o")
join_condition = F.col("o.user_id") == F.col("u.user_id")

# COMMAND ----------

# Inner Join example
(
    users_example
        .join(orders_example, join_condition, "inner")  # inner is the default join type
        .select("u.email", "o.order_id", "o.order_date")
        .show(5, truncate=False)
)

# COMMAND ----------

# Left Join example
(
    users_example
        .join(orders_example, join_condition, "left")  # can be "left_outer" too
        .select("u.email", "o.*")
        .show(truncate=False)
)

# COMMAND ----------

# Right Join example
(
    users_example
        .join(orders_example, join_condition, "right")  # can be "right_outer" too
        .select("u.email", "o.*")
        .show(truncate=False)
)

# COMMAND ----------

# Full Join example
(
    users_example
        .join(orders_example, join_condition, "full")  # can be "full_outer" or "outer" too
        .select("u.email", "o.*")
        .show(truncate=False)
)

# COMMAND ----------

# Semi Join example
(
    orders_example
        .join(users_example, join_condition, "left_semi")
        .show(truncate=False)
)

# COMMAND ----------

# Anti Join example
(
    orders_example
        .join(users_example, join_condition, "left_anti")
        .show(truncate=False)
)

# COMMAND ----------

drop_join_example_tables()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using Conditions to Filter Data

# COMMAND ----------

users = spark.table("users")
orders = spark.table("orders")

# COMMAND ----------

users.where(F.col("profession") == "Data Engineer").show(5, truncate=False)

# COMMAND ----------

users.where(F.col("profession").isin("Data Engineer", "Developer")).show(5, truncate=False)

# COMMAND ----------

orders.where(F.col("order_date").between("2025-01-01", "2025-01-31")).show(5, truncate=False)

# COMMAND ----------

(
    orders
        .where(
            F.col("order_date").between("2025-01-01", "2025-01-31")
            & (F.col("payment_method") != "debit_card")
        )
        .show(5, truncate=False)
)

# COMMAND ----------

# Comparing with NULL using == returns no rows, the same as = NULL in SQL
users.where(F.col("profession") == F.lit(None)).show(truncate=False)

# COMMAND ----------

users.where(F.col("profession").isNull()).show(5, truncate=False)

# COMMAND ----------

# Using Like
users.where(F.col("profession").like("Data%")).show(5, truncate=False)

# COMMAND ----------

# The DataFrame API has no LIKE ANY, so the patterns are combined with OR (|)
(
    users
        .where(F.col("profession").like("Data%") | F.col("profession").like("Dev%"))
        .select("country", "email", "profession")
        .show(5, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Handling Data Types with Built-In Functions

# COMMAND ----------

# Builds one row for each function and joins them with union, like the UNION ALL of the SQL version
def show_function_results(results):
    rows = [
        spark.range(1).select(
            F.lit(function_name).alias("function_name"),
            result.cast("string").alias("result")
        )
        for function_name, result in results
    ]
    reduce(DataFrame.union, rows).show(truncate=False)

# COMMAND ----------

# numeric functions
num_var = 1234.5678
num_col = F.lit(num_var)

show_function_results([
    ("ABS",        F.abs(F.lit(-num_var))),
    ("ROUND(2)",   F.round(num_col, 2)),
    ("ROUND(0)",   F.round(num_col)),
    ("POWER",      F.pow(F.lit(2), F.lit(3))),
    ("SQRT",       F.sqrt(F.lit(16))),
    ("EXP",        F.exp(F.lit(1))),
    ("RAND",       F.rand()),
    ("RAND(seed)", F.rand(42)),
    ("GREATEST",   F.greatest(F.lit(10), F.lit(20), F.lit(5))),
    ("LEAST",      F.least(F.lit(10), F.lit(20), F.lit(5))),
])

# COMMAND ----------

# string functions
string_var = "This is Spark, Spark SQL"
s = F.lit(string_var)
s_with_spaces = F.concat(F.lit(" "), s, F.lit(" "))

show_function_results([
    ("CONCAT",    F.concat(s, F.lit(" is awesome"))),
    ("SUBSTRING", F.substring(s, 8, 6)),
    ("LEFT",      F.left(s, F.lit(4))),
    ("RIGHT",     F.right(s, F.lit(3))),
    ("LEN",       F.length(F.concat(s, F.lit("     ")))),  # LEN is an alias of LENGTH in Spark SQL
    ("LENGTH",    F.length(s)),
    ("CHARINDEX", F.locate("is", s)),  # CHARINDEX(substr, str) in Spark SQL
    ("REPLACE",   F.replace(s, F.lit("Spark"), F.lit("Databricks"))),
    ("UPPER",     F.upper(s)),
    ("LOWER",     F.lower(s)),
    ("TRIM",      F.trim(s_with_spaces)),
    ("LTRIM",     F.ltrim(s_with_spaces)),
    ("RTRIM",     F.rtrim(s_with_spaces)),
    ("SPLIT",     F.to_json(F.split(s, ","))),
    ("TRANSLATE", F.translate(s, "Sk", "Xy")),
    ("LPAD",      F.lpad(s, 25, "0")),
    ("RPAD",      F.rpad(s, 25, "0")),
])

# COMMAND ----------

# date & timestamp functions
date_var = "2025-02-10 14:51:27"
d = F.lit(date_var)

show_function_results([
    ("CURRENT_TIMESTAMP",  F.current_timestamp()),
    ("NOW",                F.now()),
    ("FROM_UTC_TIMESTAMP", F.from_utc_timestamp(F.current_timestamp(), "America/Sao_Paulo")),
    ("YEAR",               F.year(d)),
    ("MONTH",              F.month(d)),
    ("DAY",                F.day(d)),
    ("DAYOFYEAR",          F.dayofyear(d)),
    ("DAYOFWEEK",          F.dayofweek(d)),
    ("DAYOFMONTH",         F.dayofmonth(d)),
    ("DATE",               F.to_date(d)),
    ("HOUR",               F.hour(d)),
    ("MINUTE",             F.minute(d)),
    ("SECOND",             F.second(d)),
    ("UNIX_TIMESTAMP",     F.unix_timestamp(d, "yyyy-MM-dd HH:mm:ss")),
    ("DATE_FORMAT (BR)",   F.date_format(d, "dd/MM/yyyy")),
])

# COMMAND ----------

# NULL handling functions
null_col = F.lit(None)

show_function_results([
    ("IFNULL",   F.ifnull(null_col, F.lit("fallback"))),
    ("COALESCE", F.coalesce(null_col, null_col, F.lit("first_non_null"))),
    ("NULLIF",   F.nullif(F.lit(10), F.lit(10))),
    ("NVL",      F.nvl(null_col, F.lit("default_value"))),
    ("NVL2",     F.nvl2(null_col, F.lit("not_null_value"), F.lit("is_null_value"))),
    ("TRY_CAST", F.lit("abc").try_cast("int")),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Grouping and Aggregating Data

# COMMAND ----------

order_details = spark.table("order_details").alias("od")
orders_alias = spark.table("orders").alias("o")

details_with_orders = order_details.join(
    orders_alias,
    F.col("od.order_id") == F.col("o.order_id")
)

aggregations = [
    F.count("*").alias("rows_quatity"),
    F.countDistinct("o.user_id").alias("distinct_users"),
    F.sum("od.unit_price").alias("total_amount"),
    F.avg("od.unit_price").alias("avg_price"),
    F.max("od.discount").alias("max_discount"),
    F.min("o.order_date").alias("min_order_date"),
]

# COMMAND ----------

# aggregate data without grouping
details_with_orders.agg(*aggregations).show(truncate=False)

# COMMAND ----------

# aggregate data with grouping
(
    details_with_orders
        .groupBy("o.payment_method")
        .agg(*aggregations)
        .show(truncate=False)
)

# COMMAND ----------

# filtering after data aggregation (the HAVING of the SQL version)
(
    details_with_orders
        .groupBy("o.payment_method")
        .agg(*aggregations)
        .where(F.col("distinct_users") > 100)
        .show(truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Combining Data with Set Operators

# COMMAND ----------

create_set_operators_example_tables()

# COMMAND ----------

countries_1 = spark.table("countries_1").select("country_code", "country")
countries_2 = spark.table("countries_2").select("country_code", "country")

print("Result from countries_1 table:")
countries_1.show(truncate=False)

print("\nResult from countries_2 table:")
countries_2.show(truncate=False)

# COMMAND ----------

# Union All Example (union keeps the duplicates, like UNION ALL)
countries_1.union(countries_2).show(truncate=False)

# COMMAND ----------

# Union Example (distinct removes the duplicates, like UNION)
countries_1.union(countries_2).distinct().show(truncate=False)

# COMMAND ----------

# Except Example (subtract returns distinct rows, like EXCEPT)
countries_1.subtract(countries_2).show(truncate=False)

# COMMAND ----------

# Intersect Example
countries_1.intersect(countries_2).show(truncate=False)

# COMMAND ----------

drop_set_operators_example_tables()
