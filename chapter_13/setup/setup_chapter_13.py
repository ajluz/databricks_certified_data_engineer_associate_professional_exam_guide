# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %pip install dbldatagen

# COMMAND ----------

import dbldatagen as dg
from pyspark.sql.types import StructType, StructField, StringType, LongType, DecimalType

LANDING_PATH = "/Volumes/workspace/bronze/landing"

# The three courses of Data's Light Academy: name, level, value, and the price as the sources write it.
COURSES = [
    ("Building a Data Lakehouse with SQL and Lakeflow", "beginner", 247.00, "R$ 247,00"),
    ("Mastering SQL on Databricks", "intermediate", 997.00, "R$ 997,00"),
    ("Data Heroes Program", "advanced", 2497.00, "R$ 2497,00"),
]
INVALID_COURSE = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
STATES = ['RO', 'AC', 'AM', 'RR', 'PA', 'AP', 'TO', 'MA', 'PI', 'CE', 'RN', 'PB', 'PE', 'AL',
          'SE', 'BA', 'MG', 'ES', 'RJ', 'SP', 'PR', 'SC', 'RS', 'MS', 'MT', 'GO', 'DF']
PROFESSIONS = ['Data Engineer', 'Data Architect', 'Data Analyst', 'BI Analyst', 'Data Scientist',
               'Business Analyst', 'ETL Developer', 'Systems Developer']
AGES = list(range(18, 51))


def _price_case(column: str) -> str:
    """SQL CASE that returns the price text of each course, as the sources write it."""
    whens = " ".join(f"when {column} = '{name}' then '{price}'" for name, _, _, price in COURSES)
    return f"case {whens} else 'R$ 0,00' end"

# COMMAND ----------

def generate_api_data(number_rows, run_as_batch=False):
    """Simulates the streaming API: writes the accesses to the sales page as JSON files to landing/stream.
    A share of the records carries invalid values on purpose: the IP 999.999.999.999, the access point
    'unknown', the course 'xxxx…', the payment method '-----' and the amount 0.00."""
    courses = [c[0] for c in COURSES] + [INVALID_COURSE]
    course_weights = [30, 21, 45, 4]
    course_values = [c[2] for c in COURSES] + [0.00]

    email_providers = ['@gmail.com', '@hotmail.com', '@outlook.com', '@uol.com', '#yahoo.com', '#google.com']
    email_weights = [39, 29, 19, 9, 2, 2]
    genders = ['M', 'F', 'X']
    gender_weights = [49, 49, 2]
    access_points = ['iphone', 'android', 'chrome', 'safari', 'firefox', 'unknown']
    access_point_weights = [30, 20, 20, 10, 15, 5]
    payment_methods = ['boleto', 'credit', 'pix', '-----']
    payment_method_weights = [24, 69, 4, 3]
    discounts = [0.05, 0.1, 0.15]
    discount_weights = [50, 35, 15]
    installments = [1, 2, 3, 10, 12]
    installment_weights = [20, 15, 5, 30, 30]
    number_unique_rows = 1000

    user_info_type = StructType([
        StructField('name', StringType()),
        StructField('age', StringType()),
        StructField('gender', StringType()),
        StructField('email', StringType()),
        StructField('profession', StringType()),
        StructField('state', StringType()),
    ])
    product_info_type = StructType([
        StructField('product_name', StringType()),
        StructField('price', StringType()),
    ])
    payment_info_type = StructType([
        StructField('discount', DecimalType(9, 2)),
        StructField('amount', DecimalType(9, 2)),
        StructField('payment_method', StringType()),
        StructField('installments', LongType()),
        StructField('installment_amount', DecimalType(9, 2)),
    ])

    spec = (
        dg.DataGenerator(spark, name="api_data", rows=number_unique_rows, uniqueValues=number_unique_rows,
                         partitions=8, randomSeedMethod='hash_fieldname')
        .withIdOutput()
        .withColumn("sale_id", LongType(), minValue=0, uniqueValues=number_unique_rows, omit=True)
        .withColumn("access_date", "timestamp", begin="2024-06-01 00:00:00", end="2025-12-31 23:59:59",
                    interval="247 seconds", baseColumn=["sale_id"])
        .withColumn("ip_address", StringType(),
                    expr="""case
                        when rand() <= 0.01 then '999.999.999.999'
                        else format_string('%d.%d.%d.%d', int(rand() * 255), int(rand() * 255), int(rand() * 255), int(rand() * 255))
                    end""",
                    baseColumn=["sale_id"])
        .withColumn("access_point", StringType(), values=access_points, weights=access_point_weights,
                    baseColumn=["sale_id"])
        .withColumn("hash", StringType(), omit=True,
                    expr="md5(concat(cast(rand() as string), sale_id, access_date, ip_address, access_point))",
                    baseColumn=["sale_id", "access_date", "ip_address", "access_point"])
        .withColumn("user_name", StringType(), omit=True,
                    expr="concat('User ', concat(left(hash, 4), substr(hash, 14, 2), right(hash, 4)))",
                    baseColumn=["hash"])
        .withColumn("email_provider", "string", random=True, omit=True, weights=email_weights,
                    values=email_providers)
        .withColumn("user_email", StringType(), omit=True,
                    expr="concat('user_', concat(left(hash, 4), substr(hash, 14, 2), right(hash, 4)), email_provider)",
                    baseColumn=["hash", "email_provider"])
        .withColumn("gender", "string", random=True, omit=True, weights=gender_weights, values=genders)
        .withColumn("profession", "string", random=True, omit=True, values=PROFESSIONS)
        .withColumn("age", "string", random=True, omit=True, values=AGES)
        .withColumn("state", StringType(), omit=True, values=STATES, baseColumn="sale_id")
        .withColumn("product_name", StringType(), omit=True, values=courses, weights=course_weights,
                    baseColumn="sale_id")
        .withColumn("value", DecimalType(9, 2), omit=True, values=course_values, weights=course_weights,
                    baseColumn=["sale_id"])
        .withColumn("price", StringType(), omit=True, expr=_price_case("product_name"),
                    baseColumn=["product_name"])
        .withColumn("discount", DecimalType(9, 2), omit=True, values=discounts, nullable=True,
                    percentNulls=0.7, weights=discount_weights, baseColumn="sale_id")
        .withColumn("discount_amount", DecimalType(9, 2), omit=True,
                    expr="cast((value * discount) as numeric(9,2))",
                    baseColumn=["sale_id", "value", "discount"])
        .withColumn("amount_paid", DecimalType(9, 2), omit=True,
                    expr="cast((value - coalesce(discount_amount, 0)) as numeric(9,2))",
                    baseColumn=["sale_id", "discount_amount", "value"])
        .withColumn("payment_method", StringType(), omit=True, values=payment_methods,
                    weights=payment_method_weights, baseColumn="sale_id")
        .withColumn("base_installments", LongType(), omit=True, values=installments,
                    weights=installment_weights, baseColumn="sale_id")
        .withColumn("installments", LongType(), omit=True,
                    expr="case when payment_method in ('boleto', 'pix') then 1 else base_installments end",
                    baseColumn=["sale_id", "base_installments", "payment_method"])
        .withColumn("installment_amount", DecimalType(9, 2), omit=True,
                    expr="cast((amount_paid / installments) as numeric(9,2))",
                    baseColumn=["sale_id", "installments", "amount_paid"])
        .withColumn("user_info", user_info_type, omit=True,
                    expr="""named_struct(
                        'name', user_name, 'age', age, 'gender', gender,
                        'email', user_email, 'profession', profession, 'state', state)""",
                    nullable=True, percentNulls=0.7,
                    baseColumn=["user_name", "age", "gender", "user_email", "profession", "state"])
        .withColumn("product_info", product_info_type, omit=True,
                    expr="""case when user_info is not null
                        then named_struct('product_name', product_name, 'price', price)
                        else null end""",
                    nullable=True, percentNulls=0.7,
                    baseColumn=["user_info", "product_name", "price"])
        .withColumn("payment_info", payment_info_type, omit=True,
                    expr="""case when product_info is not null
                        then named_struct(
                            'discount', discount, 'amount', amount_paid, 'payment_method', payment_method,
                            'installments', installments, 'installment_amount', installment_amount)
                        else null end""",
                    baseColumn=["product_info", "discount", "amount_paid", "payment_method", "installments",
                                "installment_amount"])
        .withColumn("payload",
                    StructType([
                        StructField('user_info', user_info_type),
                        StructField('product_info', product_info_type),
                        StructField('payment_info', payment_info_type),
                    ]),
                    expr="named_struct('user_info', user_info, 'product_info', product_info, 'payment_info', payment_info)",
                    baseColumn=["user_info", "product_info", "payment_info"])
    )

    df = spec.build(withStreaming=True, options={'rowsPerSecond': number_rows}).drop('id')

    writer = (
        df.writeStream
          .format('json')
          .outputMode('append')
          .queryName('generate_api_data')
          .option('checkpointLocation', f'{LANDING_PATH}/_checkpoint_stream')
    )
    if run_as_batch:
        # The Free Edition cannot keep a continuous stream running, so the query uses the AvailableNow
        # trigger: it writes what is available and stops. Outside the Free Edition, call the function
        # with run_as_batch=False and the query keeps delivering data as a continuous stream.
        query = writer.trigger(availableNow=True).start(f'{LANDING_PATH}/stream')
        query.awaitTermination()
        print(f"API data written to '{LANDING_PATH}/stream'.")
    else:
        query = writer.start(f'{LANDING_PATH}/stream')
        print(f"Streaming query '{query.name}' is writing API data to '{LANDING_PATH}/stream'.")
    return query

# COMMAND ----------

def generate_files_data(number_rows):
    """Simulates the files of the companies: writes one CSV file per call to landing/files,
    one row per employee enrolled in a course, with the price and the discount as text."""
    genders = ['M', 'F']
    courses = [c[0] for c in COURSES]
    companies = ['Company A', 'Company B', 'Company C', 'Company D', 'Company E', 'Company F', 'Company G',
                 'Company H', 'Company I', 'Company J', 'Company L', 'Company M', 'Company N']
    company_weights = [30, 5, 3, 2, 10, 1, 5, 15, 1, 8, 5, 12, 7]

    spec = (
        dg.DataGenerator(spark, name="file_data", rows=number_rows, uniqueValues=number_rows,
                         partitions=8, randomSeedMethod='hash_fieldname')
        .withIdOutput()
        .withColumn("sale_id", LongType(), minValue=0, uniqueValues=number_rows, omit=True)
        .withColumn("sale_date", "date", begin="2024-06-01", end="2025-12-31", interval="10 days",
                    random=True, baseColumn=["sale_id"])
        .withColumn("company_name", StringType(), values=companies, weights=company_weights,
                    baseColumn=["sale_id"])
        .withColumn("gender", "string", random=True, values=genders)
        .withColumn("hash", StringType(), omit=True,
                    expr="md5(concat(cast(rand() as string), sale_id, sale_date, company_name, gender))",
                    baseColumn=["sale_id", "sale_date", "company_name", "gender"])
        .withColumn("employee_name", StringType(),
                    expr="concat('Employee ', concat(left(hash, 4), substr(hash, 14, 2), right(hash, 4)))",
                    baseColumn=["hash"])
        .withColumn("email_provider", "string", omit=True,
                    expr="concat('@', replace(lower(company_name), ' ', ''), '.com.br')",
                    baseColumn=["company_name"])
        .withColumn("employee_email", StringType(),
                    expr="concat(lower(replace(employee_name, ' ', '_')), email_provider)",
                    baseColumn=["employee_name", "email_provider"])
        .withColumn("profession", "string", random=True, values=PROFESSIONS)
        .withColumn("age", "string", random=True, values=AGES)
        .withColumn("state", StringType(), values=STATES, baseColumn="sale_id")
        .withColumn("course", StringType(), values=courses, baseColumn="sale_id")
        .withColumn("price", StringType(), expr=_price_case("course"), baseColumn=["course"])
        .withColumn("discount", StringType(),
                    expr="""case
                        when company_name in ('Company A', 'Company G', 'Company H') then '5%'
                        when company_name in ('Company F', 'Company D', 'Company E') then '10%'
                        else '15%' end""",
                    baseColumn=["sale_id", "company_name"])
    )

    df = spec.build().drop('id')
    output_path = f'{LANDING_PATH}/files'
    df.coalesce(1).write.format('csv').mode('append').option('header', True).option('sep', ',').save(output_path)

    # keep only the CSV files in the folder
    for file in dbutils.fs.ls(output_path):
        if any(marker in file.name for marker in ['_committed', '_started', '_SUCCESS']):
            dbutils.fs.rm(file.path)

    print(f"A CSV file with {number_rows} rows was written to '{output_path}'.")

# COMMAND ----------

def generate_database_data(type_of_data='initial setup'):
    """Simulates the CDC process of the course database: writes change records to landing/database.
    'initial setup' writes the insert of the three courses (and resets the folder), 'update row' changes
    the price of the first course to 147.00, and 'delete row' deletes it."""
    output_path = f'{LANDING_PATH}/database'
    first_name, first_level, _, _ = COURSES[0]

    if type_of_data == 'initial setup':
        rows = " UNION ALL ".join(
            f"""SELECT md5('{name}') AS course_uuid, '{name}' AS course_name, '{level}' AS course_level,
                       {value:.2f} AS course_value, 'insert' AS change_type, current_timestamp() AS change_timestamp"""
            for name, level, value, _ in COURSES
        )
        mode = 'overwrite'
    elif type_of_data in ('update row', 'delete row'):
        change_type = 'update' if type_of_data == 'update row' else 'delete'
        rows = f"""SELECT md5('{first_name}') AS course_uuid, '{first_name}' AS course_name,
                          '{first_level}' AS course_level, 147.00 AS course_value,
                          '{change_type}' AS change_type, current_timestamp() AS change_timestamp"""
        mode = 'append'
    else:
        raise ValueError(f"type_of_data must be 'initial setup', 'update row' or 'delete row', got {type_of_data!r}")

    spark.sql(rows).coalesce(1).write.format('csv').option('header', True).option('sep', ',').mode(mode).save(output_path)
    print(f"The {type_of_data} change records were written to '{output_path}'.")

# COMMAND ----------

# The schemas of the layers and the landing volume (Chapter 13, Creating the Environment)
ENVIRONMENT_STATEMENTS = [
    """
CREATE SCHEMA IF NOT EXISTS workspace.bronze
    """,
    """
CREATE SCHEMA IF NOT EXISTS workspace.silver
    """,
    """
CREATE SCHEMA IF NOT EXISTS workspace.gold
    """,
    """
CREATE VOLUME IF NOT EXISTS workspace.bronze.landing
    """
]

# The date dimension of the Gold Layer: a regular Delta table, created once by the setup
DIM_DATE_STATEMENTS = [
    """
CREATE OR REPLACE TABLE workspace.gold.dim_date (
  sk_date BIGINT GENERATED BY DEFAULT AS IDENTITY,
  full_date DATE,
  year INT,
  month_name STRING,
  month INT,
  day_of_week INT,
  weekday_name STRING,
  is_weekday BOOLEAN,
  day_of_month INT,
  is_last_day_of_month BOOLEAN,
  day_of_year INT,
  week_of_year INT,
  bimester INT,
  quarter INT,
  semester INT,
  load_date TIMESTAMP
)
TBLPROPERTIES ("quality" = "gold")
    """,
    """
INSERT INTO workspace.gold.dim_date (
  full_date, year, month_name, month, day_of_week, weekday_name,
  is_weekday, day_of_month, is_last_day_of_month, day_of_year,
  week_of_year, bimester, quarter, semester, load_date
)
  SELECT
    full_date,
    year(full_date) AS year,
    date_format(full_date, 'MMMM') AS month_name,
    month(full_date) AS month,
    dayofweek(full_date) AS day_of_week,
    date_format(full_date, 'EEEE') AS weekday_name,
    weekday(full_date) < 5 AS is_weekday,
    dayofmonth(full_date) AS day_of_month,
    full_date = last_day(full_date) AS is_last_day_of_month,
    dayofyear(full_date) AS day_of_year,
    weekofyear(full_date) AS week_of_year,
    CAST(ceil(month(full_date) / 2) AS INT) AS bimester,
    quarter(full_date) AS quarter,
    CAST(ceil(month(full_date) / 6) AS INT) AS semester,
    current_timestamp() AS load_date
  FROM (
    SELECT explode(
      sequence(to_date('2024-06-01'), to_date('2026-12-31'), INTERVAL 1 DAY)
    ) AS full_date
  )
    """
]


def create_environment():
    for statement in ENVIRONMENT_STATEMENTS:
        spark.sql(statement)
    if spark.catalog.tableExists("workspace.gold.dim_date"):
        print("workspace.gold.dim_date already exists: the calendar is created only once.")
    else:
        for statement in DIM_DATE_STATEMENTS:
            spark.sql(statement)
        print("workspace.gold.dim_date created.")
    print("Schemas workspace.bronze, workspace.silver, workspace.gold and volume workspace.bronze.landing are ready.")


def cleanup_chapter_13():
    """Drops the three schemas of the case, with their tables and the landing volume.
    Delete academy_pipeline from the Jobs & Pipelines page first: deleting the pipeline does not drop the tables it maintains, and DROP SCHEMA ... CASCADE removes them."""
    for schema in ["gold", "silver", "bronze"]:
        spark.sql(f"DROP SCHEMA IF EXISTS workspace.{schema} CASCADE")
        print(f"schema workspace.{schema} dropped")

# COMMAND ----------

create_environment()
