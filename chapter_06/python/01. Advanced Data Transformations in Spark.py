# Databricks notebook source
# MAGIC %md
# MAGIC # Advanced Data Transformations in Spark – Python Version
# MAGIC
# MAGIC The same steps as the notebook of the same name in the chapter_06 folder, written with the DataFrame API instead of Spark SQL.

# COMMAND ----------

# MAGIC %run "../setup/setup_chapter_06"

# COMMAND ----------

generate_and_write_to_volume("06")

# COMMAND ----------

spark.catalog.setCurrentCatalog("workspace")
spark.catalog.setCurrentDatabase("default")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ### Working with Window Functions

# COMMAND ----------

create_window_functions_example_tables()

# COMMAND ----------

products = spark.table("products")
revenue = spark.table("revenue_by_course_level_and_quarter")

# COMMAND ----------

# Book - example for figure 6.1
level_order = (
    F.when(F.col("level") == "beginner", 1)
     .when(F.col("level") == "intermediate", 2)
     .when(F.col("level") == "advanced", 3)
)

(
    products
        .select(
            "level",
            "product_id",
            F.col("base_price").alias("unit_price"),
            F.sum("base_price").over(Window.partitionBy()).alias("OVER"),
            F.sum("base_price").over(Window.partitionBy("level")).alias("PARTITION BY"),
            F.sum("base_price").over(
                Window.partitionBy("level")
                      .orderBy("base_price", "product_id")
                      .rowsBetween(Window.unboundedPreceding, Window.currentRow)
            ).alias("ROWS BETWEEN")
        )
        .orderBy(level_order)
        .show(truncate=False)
)

# COMMAND ----------

# Over Order By Explanation
(
    products
        .select(
            "level",
            "product_name",
            "base_price",
            F.row_number().over(Window.orderBy(F.col("base_price").desc())).alias("price_rank")
        )
        .orderBy(F.col("base_price").asc())
        .show(truncate=False)
)

# COMMAND ----------

# Over Partition By Explanation
(
    products
        .select(
            "level",
            "product_name",
            "base_price",
            F.row_number().over(
                Window.partitionBy("level").orderBy(F.col("base_price").desc())
            ).alias("price_rank")
        )
        .orderBy(F.col("base_price").asc())
        .show(truncate=False)
)

# COMMAND ----------

# Over Rows Between Explanation
(
    revenue
        .where(F.col("level") == "intermediate")
        .select(
            "level", "year", "quarter", "revenue",
            F.sum("revenue").over(
                Window.partitionBy("level")
                      .orderBy("year", "quarter")
                      .rowsBetween(Window.unboundedPreceding, Window.currentRow)
            ).alias("running_revenue")
        )
        .orderBy("level", "year", "quarter")
        .show(truncate=False)
)

# COMMAND ----------

# Aggregation Window Functions
by_level = Window.partitionBy("level")

(
    revenue
        .select(
            "level",
            F.sum("revenue").over(by_level).alias("sum_revenue_by_course_level"),
            F.avg("revenue").over(by_level).alias("avg_revenue_by_course_level")
        )
        .distinct()
        .orderBy("level")
        .show(truncate=False)
)

# COMMAND ----------

# Ranking Functions
by_level_price_desc = Window.partitionBy("level").orderBy(F.col("base_price").desc())

(
    products
        .where(F.col("level") == "intermediate")
        .select(
            "level",
            "product_name",
            "base_price",
            F.row_number().over(by_level_price_desc).alias("row_number"),
            F.dense_rank().over(by_level_price_desc).alias("dense_rank"),
            F.rank().over(by_level_price_desc).alias("rank")
        )
        .orderBy("level")
        .show()
)

# COMMAND ----------

# Offset Functions
by_level_quarter = Window.partitionBy("level").orderBy("year", "quarter")

(
    revenue
        .where(F.col("level") == "advanced")
        .select(
            "level", "year", "quarter", "revenue",
            F.lag("revenue", 1, 0).over(by_level_quarter).alias("previous_quarter_sales"),
            F.lead("revenue", 1, 0).over(by_level_quarter).alias("next_quarter_sales"),
            F.first_value("revenue").over(by_level_quarter).alias("first_value"),
            F.last_value("revenue").over(
                # need to used Rows between to catch last_value with partition by
                by_level_quarter.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
            ).alias("last_value")
        )
        .orderBy("level", "year", "quarter")
        .show(truncate=False)
)

# COMMAND ----------

drop_window_functions_example_tables()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Working with Common Table Expressions

# COMMAND ----------

# get last 2 orders from each user -> focus on user_id = 5
# In the DataFrame API, a DataFrame stored in a variable plays the role of the CTE
orders = spark.table("orders")
users = spark.table("users")

last_orders_by_user = orders.withColumn(
    "rn",
    F.row_number().over(Window.partitionBy("user_id").orderBy(F.col("order_date").desc()))
)

(
    last_orders_by_user.alias("cte")
        .join(users.alias("u"), F.col("cte.user_id") == F.col("u.user_id"))
        .where(F.col("rn") <= 2)
        .select("u.user_id", "u.email", "cte.order_id", "cte.order_date")
        .orderBy("user_id", F.col("order_date").desc())
        .show(10, truncate=False)
)

# COMMAND ----------

(
    orders
        .where(F.col("user_id") == 5)
        .orderBy(F.col("order_date").desc())
        .show(truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Working with the QUALIFY Statement

# COMMAND ----------

# The DataFrame API has no QUALIFY, so the window function becomes a column, which is filtered and dropped
(
    orders.alias("o")
        .join(users.alias("u"), F.col("o.user_id") == F.col("u.user_id"))
        .select("u.user_id", "u.email", "o.order_id", "o.order_date")
        .withColumn(
            "rn",
            F.row_number().over(Window.partitionBy("user_id").orderBy(F.col("order_date").desc()))
        )
        .where(F.col("rn") <= 2)
        .drop("rn")
        .orderBy("user_id")
        .show(10, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Working With ARRAY Data

# COMMAND ----------

# Common Built-in functions to handle array
def int_array(*values):
    return F.array(*[F.lit(value) for value in values])

(
    spark.range(1)
        .select(
            int_array(100, 200, 300, 400).alias("generated_array"),
            int_array(100, 200, 300, 400)[0].alias("first_element"),
            int_array(100, 200, 300, 400)[2].alias("third_element"),
            F.concat(int_array(100, 200, 300), int_array(400, 500)).alias("merge_arrays"),
            F.array_distinct(int_array(200, 100, 100, 300, 300)).alias("distinct_array"),
            F.array_sort(int_array(200, 100, 300)).alias("sort_array"),
            F.sequence(F.lit(1), F.lit(20), F.lit(4)).alias("step_array")
        )
        .show(truncate=False)
)

# COMMAND ----------

# generating arrays based on table column data
# collect_set keeps only the distinct values, like ARRAY_AGG(DISTINCT ...)
products.agg(F.collect_set("level").alias("distinct_categories")).show(truncate=False)

# COMMAND ----------

array_products_by_order = spark.read.json(
    "/Volumes/workspace/default/chapter_06/array_products_by_order/json"
)

# before exploding
print("Result from array_products_by_order files before using EXPLODE function:")
array_products_by_order.show(5, truncate=False)

# after exploding
print("\nResult from array_products_by_order files after using EXPLODE function:")
(
    array_products_by_order
        .select(
            "order_id",
            "array_products",
            F.explode("array_products").alias("product_id")
        )
        .show(10, truncate=False)
)

# COMMAND ----------

# filtering an array column
(
    array_products_by_order
        .where(F.array_contains("array_products", 2))
        .select("order_id", "array_products")
        .show(5, truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Working With JSON Nested Data

# COMMAND ----------

create_json_example_tables()

# COMMAND ----------

# order_details_by_id_string is a string column with JSON content
# order_details_by_id_struct is a column with struct datatype
order_details_json = spark.table("order_details_json")

order_details_json.limit(5).display()

# COMMAND ----------

# get_json_object accesses subfields in JSON strings, like the : syntax of SQL
json_string = F.col("order_details_by_id_string")

(
    order_details_json
        .select(
            "order_id",
            F.get_json_object(json_string, "$.product_id").alias("product_id"),
            F.get_json_object(json_string, "$.unit_price").alias("unit_price"),
            F.get_json_object(json_string, "$.discount").alias("discount")
        )
        .show(5, truncate=False)
)

# COMMAND ----------

# It's possible to use . syntax in column names to access subfields within a struct column
(
    order_details_json
        .select(
            "order_id",
            F.col("order_details_by_id_struct.product_id").alias("product_id"),
            F.col("order_details_by_id_struct.unit_price").alias("unit_price"),
            F.col("order_details_by_id_struct.discount").alias("discount")
        )
        .show(5, truncate=False)
)

# COMMAND ----------

# It's possible to use both patterns to join or filter data
od = order_details_json.alias("od")
p = products.alias("p")

(
    od.join(p, F.get_json_object(F.col("od.order_details_by_id_string"), "$.product_id") == F.col("p.product_id"))
      .select(
          "od.order_id",
          F.get_json_object(F.col("od.order_details_by_id_string"), "$.product_id").alias("product_id"),
          "p.product_name",
          F.get_json_object(F.col("od.order_details_by_id_string"), "$.unit_price").alias("unit_price"),
          F.get_json_object(F.col("od.order_details_by_id_string"), "$.discount").alias("discount")
      )
      .show(5, truncate=False)
)

(
    od.join(p, F.col("od.order_details_by_id_struct.product_id") == F.col("p.product_id"))
      .select(
          "od.order_id",
          F.col("od.order_details_by_id_struct.product_id").alias("product_id"),
          "p.product_name",
          F.col("od.order_details_by_id_struct.unit_price").alias("unit_price"),
          F.col("od.order_details_by_id_struct.discount").alias("discount")
      )
      .show(5, truncate=False)
)

# COMMAND ----------

# converting json string column to struct data type using from_json
schema_from_column = "STRUCT<product_id: BIGINT, unit_price: DOUBLE, discount: DOUBLE>"

(
    order_details_json
        .select(
            "order_id",
            F.from_json("order_details_by_id_string", schema_from_column).alias("order_details_by_id_struct")
        )
        .limit(5)
        .display()
)

# COMMAND ----------

# SCHEMA_OF_JSON_AGG defines a common schema from all records of the dataset dinamically
# It has no dedicated Python function, so it is called by name with call_function
schema_from_column = (
    order_details_json
        .agg(F.call_function("schema_of_json_agg", F.col("order_details_by_id_string")).alias("schema_from_col"))
        .collect()[0]["schema_from_col"]
)

print(f'schema from column [order_details_by_id_string]:"{schema_from_column}"\n')

(
    order_details_json
        .select(
            "order_id",
            F.from_json("order_details_by_id_string", schema_from_column).alias("order_details_by_id_struct")
        )
        .limit(5)
        .display()
)

# COMMAND ----------

# converting a column with struct data type to JSON string using to_json
(
    order_details_json
        .select(
            "order_id",
            F.to_json("order_details_by_id_struct").alias("order_details_by_id_string")
        )
        .limit(5)
        .display()
)

# COMMAND ----------

# using the struct function to create a single struct column from multiple columns, like NAMED_STRUCT
(
    spark.table("order_details")
        .select(
            "order_id",
            F.struct("product_id", "unit_price", "discount").alias("order_details_by_id_struct")
        )
        .limit(5)
        .display()
)

# COMMAND ----------

drop_json_example_tables()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Working With VARIANT Data Type

# COMMAND ----------

create_variant_example_tables()

# COMMAND ----------

order_details_variant = spark.table("order_details_variant")

(
    order_details_variant
        # .where(F.col("order_id").isin(2000, 2001, 2002, 2005))
        .orderBy("order_id")
        .show(truncate=False)
)

# COMMAND ----------

# Using SCHEMA_OF_JSON_AGG function to define a common schema from all records of the dataset dinamically
schema_from_column = (
    order_details_variant
        .agg(F.call_function("schema_of_json_agg", F.col("order_details_by_id_string")).alias("schema_from_col"))
        .collect()[0]["schema_from_col"]
)

print(f'schema from column [order_details_by_id_string]:"{schema_from_column}"\n')

# Since we have multiples schemas in the same column define a struct field would mess up the schema
(
    order_details_variant
        .select(
            "order_id",
            F.from_json("order_details_by_id_string", schema_from_column).alias("order_details_by_id_struct")
        )
        .orderBy("order_id")
        .display()
)

# COMMAND ----------

# It's possible to use parse_json function to convert a json string column to variant data type
# A DataFrame stored in a variable plays the role of the temporary view
order_details_by_id_variant = (
    order_details_variant
        .where(F.col("order_id") != 2005)
        .select(
            "order_id",
            F.parse_json("order_details_by_id_string").alias("order_details_by_id_variant")
        )
        .orderBy("order_id")
)

order_details_by_id_variant.printSchema()

order_details_by_id_variant.show(3, truncate=False)

# COMMAND ----------

# variant_get accesses subfields in a variant field and casts them, like the : and :: syntax of SQL
# It returns NULL for the rows that do not contain the path being accessed
variant_col = F.col("order_details_by_id_variant")

(
    order_details_by_id_variant
        .select(
            "order_id",
            F.variant_get(variant_col, "$.id", "int").alias("product_id"),
            F.variant_get(variant_col, "$.unit_price", "double").alias("unit_price"),
            F.variant_get(variant_col, "$.auto_renew", "boolean").alias("auto_renew"),
            F.variant_get(variant_col, "$.currency", "string").alias("currency")
        )
        .orderBy("order_id")
        .show()
)

# COMMAND ----------

# Use schema_of_variant function to return the schema for each row within the column
(
    order_details_by_id_variant
        .select(F.schema_of_variant(variant_col).alias("variant_row_schema"))
        .show(truncate=False)
)

# COMMAND ----------

# Use schema_of_variant_agg function to return common schema for all rows within the dataset
(
    order_details_by_id_variant
        .agg(F.schema_of_variant_agg(variant_col).alias("variant_common_schema"))
        .collect()[0]["variant_common_schema"]
)

# COMMAND ----------

# It's possible to use try_parse_json function to handle columns with broken json strings
# the order_id 2005 has a broken json string. It will return NULL for that row
(
    order_details_variant
        .where(F.col("order_id") == 2005)
        .select(
            "order_id",
            "order_details_by_id_string",
            F.try_parse_json("order_details_by_id_string").alias("order_details_by_id_variant")
        )
        .orderBy("order_id")
        .show(truncate=False)
)

# COMMAND ----------

drop_variant_example_tables()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Working With PIVOT, UNPIVOT and Grouping Sets

# COMMAND ----------

create_pivot_example_tables()

# COMMAND ----------

pivot_example = spark.table("pivot_example")

pivot_example.show(5, truncate=False)

# COMMAND ----------

# Using pivot on the DataFrame API
(
    pivot_example
        .groupBy("year_month")
        .pivot("level", ["beginner", "intermediate", "advanced"])
        .sum("qty")
        .orderBy("year_month")
        .show(5, truncate=False)
)

# COMMAND ----------

# Creating a dynamic pivot
# The values are read from the table and passed to pivot as a list
# If the list is omitted, pivot reads the distinct values on its own
levels = [row["level"] for row in pivot_example.select("level").distinct().collect()]

print(f"pivot_columns are: {levels}\n")

(
    pivot_example
        .groupBy("year_month")
        .pivot("level", levels)
        .sum("qty")
        .orderBy("year_month")
        .show(truncate=False)
)

# COMMAND ----------

create_unpivot_example_tables()

# COMMAND ----------

unpivot_example = spark.table("unpivot_example")

unpivot_example.show(5, truncate=False)

# COMMAND ----------

# Using unpivot on the DataFrame API
# UNPIVOT in SQL excludes the NULL values by default, and the unpivot method keeps them, so they are filtered
(
    unpivot_example
        .unpivot(
            ids=["year_month"],
            values=["advanced", "beginner", "intermediate"],
            variableColumnName="level",
            valueColumnName="qty"
        )
        .where(F.col("qty").isNotNull())
        .orderBy("year_month", "level")
        .show(5, truncate=False)
)

# COMMAND ----------

drop_pivot_example_tables()
drop_unpivot_example_tables()

# COMMAND ----------

create_grouping_sets_example_tables()

# COMMAND ----------

grouping_sets_example = spark.table("grouping_sets_example")

# COMMAND ----------

# Using union to handle multiple group by clauses
group_by_all = grouping_sets_example.agg(
    F.lit(None).cast("string").alias("level"),
    F.lit(None).cast("string").alias("year_month"),
    F.sum("qty").alias("qty")
)

group_by_level = grouping_sets_example.groupBy("level").agg(
    F.lit(None).cast("string").alias("year_month"),
    F.sum("qty").alias("qty")
)

group_by_level_and_year_month = grouping_sets_example.groupBy("level", "year_month").agg(
    F.sum("qty").alias("qty")
)

(
    group_by_all
        .unionByName(group_by_level)
        .unionByName(group_by_level_and_year_month)
        .orderBy("year_month", "level")
        .show(10)
)

# COMMAND ----------

# Using groupingSets to handle multiple group by clauses
(
    grouping_sets_example
        .groupingSets(
            [
                [],                       # group by all
                ["level"],                # group by level
                ["level", "year_month"],  # group by level and year_month
            ],
            "level", "year_month"
        )
        .agg(F.sum("qty").alias("qty"))
        .orderBy("year_month", "level")
        .show(10)
)

# COMMAND ----------

# Using rollup
(
    grouping_sets_example
        .rollup("level", "year_month")
        .agg(F.sum("qty").alias("qty"))
        .orderBy("year_month", "level")
        .show(10)
)

# COMMAND ----------

# Using cube
(
    grouping_sets_example
        .cube("level", "year_month")
        .agg(F.sum("qty").alias("qty"))
        .orderBy("year_month", "level")
        .show(10)
)

# COMMAND ----------

drop_grouping_sets_example_tables()
