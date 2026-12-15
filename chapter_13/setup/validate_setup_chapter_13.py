# Databricks notebook source
# MAGIC %md
# MAGIC # Chapter 13 — Validation of the setup
# MAGIC
# MAGIC Runs the validation tests of `setup_chapter_13` in a separate volume, `workspace.bronze.landing_validation`,
# MAGIC so the tests never touch the landing data of the chapter. Run the cells in order (**Run all** works): test 3
# MAGIC restarts the Python interpreter on purpose and reloads the setup in the cells that follow.
# MAGIC
# MAGIC The continuous mode (`run_as_batch=False`) is not tested here, because the Free Edition cannot keep a
# MAGIC streaming query running.

# COMMAND ----------

# MAGIC %run ./setup_chapter_13

# COMMAND ----------

VALIDATION_VOLUME = "workspace.bronze.landing_validation"
VALIDATION_PATH = "/Volumes/workspace/bronze/landing_validation"

# Start from an empty validation volume.
spark.sql(f"DROP VOLUME IF EXISTS {VALIDATION_VOLUME}")
spark.sql(f"CREATE VOLUME {VALIDATION_VOLUME}")
use_landing_path(VALIDATION_PATH)
API_ROWS_PER_FILE = 400  # small files, so a batch spans several files and the recovery tests can use them
create_environment()

# COMMAND ----------

import re
from decimal import Decimal
from pyspark.sql import functions as F
from pyspark.sql.window import Window

TIMESTAMP_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$"
COURSE_PRICES = {name: price for name, _, price in COURSES}


def check(condition, message):
    if not condition:
        raise AssertionError(f"FAILED: {message}")
    print(f"PASSED: {message}")


def api_df():
    """The API files as Auto Loader would read them: schema inferred from the JSON."""
    return spark.read.json(STREAM_PATH)


def api_flat():
    """One row per access with the payload fields as columns, and access_date as a timestamp."""
    return api_df().select(
        "access_id", "access_date", "ip_address", "access_point",
        F.to_timestamp("access_date").alias("access_ts"),
        F.col("payload.user_info").isNotNull().alias("has_user"),
        F.col("payload.product_info").isNotNull().alias("has_product"),
        F.col("payload.payment_info").isNotNull().alias("has_payment"),
        "payload.user_info.*",
        "payload.product_info.*",
        "payload.payment_info.*",
    )


def stream_files():
    return {f.name: (f.size, f.modificationTime) for f in dbutils.fs.ls(STREAM_PATH)}

# COMMAND ----------

# MAGIC %md ## Test 1 — Initial generation

# COMMAND ----------

batch1 = generate_api_data(1000, run_as_batch=True)
df = api_flat()
check(df.count() == 1000, "exactly 1,000 records exist")
check(df.select("access_id").distinct().count() == 1000, "all access IDs are unique")
check(df.agg(F.min("access_id"), F.max("access_id")).first() == (1, 1000), "access IDs go from 1 to 1,000")
check(df.filter(~F.col("access_date").rlike(TIMESTAMP_PATTERN) | F.col("access_ts").isNull()).count() == 0,
      "all timestamps are valid ISO 8601 values in UTC")

schema = api_df().schema
check([f.name for f in schema.fields] == ["access_date", "access_id", "access_point", "ip_address", "payload"],
      "top-level fields of the JSON contract (inferred in alphabetical order)")
payload = {f.name: sorted(c.name for c in f.dataType.fields) for f in schema["payload"].dataType.fields}
check(payload == {
    "user_info": ["age", "country", "email", "gender", "name", "profession"],
    "product_info": ["price", "product_name"],
    "payment_info": ["amount", "discount", "installment_amount", "installments", "payment_method"],
}, "nested payload structure of the JSON contract")
check(dict((f.name, f.dataType.simpleString()) for f in schema.fields)["access_id"] == "bigint",
      "access_id is a BIGINT")

# COMMAND ----------

# MAGIC %md ## Test 2 — Incremental generation

# COMMAND ----------

last_date_batch1 = api_flat().agg(F.max("access_ts")).first()[0]
batch2 = generate_api_data(500, run_as_batch=True)
df = api_flat()
new = df.filter(F.col("access_id") > 1000)
check(new.count() == 500, "exactly 500 new records were generated")
check(df.count() == 1500, "exactly 1,500 accumulated records exist")
check(df.select("access_id").distinct().count() == 1500, "exactly 1,500 distinct access IDs exist")
check(new.agg(F.min("access_id")).first()[0] == 1001, "the new batch starts at access ID 1,001")
check(new.agg(F.min("access_ts")).first()[0] > last_date_batch1, "all new timestamps occur after the previous batch")
check(new.agg(F.min("access_ts")).first()[0].date() > last_date_batch1.date(),
      "the new batch starts on a calendar day after the previous batch")

# COMMAND ----------

# MAGIC %md ## Test 3 — Persistence across a Python restart
# MAGIC The next cell restarts the interpreter: every variable and function is lost, and the following cells reload them.

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./setup_chapter_13

# COMMAND ----------

use_landing_path("/Volumes/workspace/bronze/landing_validation")
API_ROWS_PER_FILE = 400

from decimal import Decimal
from pyspark.sql import functions as F
from pyspark.sql.window import Window

TIMESTAMP_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$"
COURSE_PRICES = {name: price for name, _, price in COURSES}


def check(condition, message):
    if not condition:
        raise AssertionError(f"FAILED: {message}")
    print(f"PASSED: {message}")


def api_df():
    return spark.read.json(STREAM_PATH)


def api_flat():
    return api_df().select(
        "access_id", "access_date", "ip_address", "access_point",
        F.to_timestamp("access_date").alias("access_ts"),
        F.col("payload.user_info").isNotNull().alias("has_user"),
        F.col("payload.product_info").isNotNull().alias("has_product"),
        F.col("payload.payment_info").isNotNull().alias("has_payment"),
        "payload.user_info.*", "payload.product_info.*", "payload.payment_info.*",
    )


def stream_files():
    return {f.name: (f.size, f.modificationTime) for f in dbutils.fs.ls(STREAM_PATH)}


check("batch1" not in globals(), "the Python interpreter was restarted (variables of tests 1 and 2 are gone)")
state = _read_state(API_STATE_FILE)
check(state["last_access_id"] == 1500, "the generation state was restored from the volume: last access_id 1,500")

files_before = stream_files()
batch3 = generate_api_data(200, run_as_batch=True)
check(batch3["first_access_id"] == 1501, "the next access ID is 1,501")
check(api_flat().count() == 1700, "exactly 1,700 accumulated records exist")
files_after = stream_files()
check(all(files_after.get(name) == info for name, info in files_before.items()),
      "previously generated files were not overwritten (same names, sizes, and modification times)")

# COMMAND ----------

# MAGIC %md ## Test 4 — Generation beyond the previous limit of 1,000 unique rows

# COMMAND ----------

batch4 = generate_api_data(12_000, run_as_batch=True)
df = api_flat()
total = df.count()
check(total == 13_700, "12,000 new records generated in one execution")
check(df.select("access_id").distinct().count() == total, "access IDs do not cycle")
check(df.select("access_ts").distinct().count() == total, "timestamps do not cycle: every access has its own timestamp")
ordered = df.withColumn("previous_ts", F.lag("access_ts").over(Window.orderBy("access_id")))
check(ordered.filter(F.col("access_ts") <= F.col("previous_ts")).count() == 0,
      "timestamps strictly increase with access_id across all executions")
check(df.agg(F.max("access_id")).first()[0] == 13_700, "access IDs are sequential: the last one is 13,700")
print(f"Batch 4: {batch4}")

# COMMAND ----------

# MAGIC %md ## Test 5 — Internationalization

# COMMAND ----------

generate_files_data(5000)
files = spark.read.option("header", True).csv(FILES_PATH)
df = api_flat()

check("state" not in df.columns and "state" not in files.columns, "no generated schema contains the state column")
check(files.columns == FILES_COLUMNS, "corporate CSV columns are in the expected order")
check(df.filter(F.col("country").isNotNull() & ~F.col("country").isin(COUNTRIES)).count() == 0
      and files.filter(~F.col("country").isin(COUNTRIES)).count() == 0,
      "all countries belong to the Chapter 7 country list")
raw_text = spark.read.text([STREAM_PATH, FILES_PATH])
check(raw_text.filter(F.col("value").contains("R$") | F.col("value").rlike(r"\$ ?\d+,\d{2}")).count() == 0,
      "no Brazilian currency formatting remains")
check(df.filter(F.col("payment_method").isin("boleto", "pix", "credit")).count() == 0,
      "no payment method uses boleto, pix, or credit")
check(df.filter(F.col("payment_method").isNotNull()
                & ~F.col("payment_method").isin(VALID_PAYMENT_METHODS + [INVALID_PAYMENT_METHOD])).count() == 0,
      "payment methods are the Chapter 7 methods, plus the invalid '-----'")
check(files.filter(F.col("employee_email").endswith(".com.br")).count() == 0
      and df.filter(F.col("email").contains(".com.br")).count() == 0,
      "no e-mail address uses .com.br")

# COMMAND ----------

# MAGIC %md ## Test 6 — Business consistency

# COMMAND ----------

df = api_flat()
price_map = F.create_map(*[x for name, price in COURSE_PRICES.items() for x in (F.lit(name), F.lit(f"$ {price:.2f}"))])
value_map = F.create_map(*[x for name, price in COURSE_PRICES.items()
                           for x in (F.lit(name), F.lit(price).cast("decimal(9,2)"))])
products = df.filter("has_product")
valid = products.filter(F.col("product_name") != INVALID_COURSE)
check(valid.filter(~F.col("product_name").isin(list(COURSE_PRICES))).count() == 0,
      "valid course names match the course catalog")
check(valid.filter(F.col("price") != price_map[F.col("product_name")]).count() == 0,
      "API prices correspond to their courses")

sales = (df.filter("has_payment")
         .withColumn("course_value", F.coalesce(value_map[F.col("product_name")], F.lit(0).cast("decimal(9,2)")))
         .withColumn("discount_d", F.col("discount").cast("decimal(9,2)"))
         .withColumn("amount_d", F.col("amount").cast("decimal(9,2)"))
         .withColumn("installment_d", F.col("installment_amount").cast("decimal(9,2)")))
expected_amount = (F.col("course_value")
                   - F.round(F.col("course_value") * F.coalesce(F.col("discount_d"), F.lit(0)), 2)).cast("decimal(9,2)")
check(sales.filter(F.col("amount_d") != expected_amount).count() == 0,
      "discounts and amounts are calculated from the course price")
check(sales.filter(F.col("installment_d") != F.round(F.col("amount_d") / F.col("installments"), 2)).count() == 0,
      "installment amounts are the amount divided by the installments")
check(sales.filter((F.col("payment_method") != "credit_card") & (F.col("installments") != 1)).count() == 0,
      "only credit card payments have more than one installment")
check(sales.filter(~F.col("installments").isin(1, 2, 3, 10, 12)).count() == 0, "installments are 1, 2, 3, 10, or 12")
check(df.filter(F.col("has_product") & ~F.col("has_user")).count() == 0
      and df.filter(F.col("has_payment") & ~F.col("has_product")).count() == 0,
      "nested structures are consistent: payment implies product, product implies user")

journey = {
    "anonymous accesses": df.filter(~F.col("has_user")).count(),
    "identified accesses without a product": df.filter(F.col("has_user") & ~F.col("has_product")).count(),
    "product interactions without payment": df.filter(F.col("has_product") & ~F.col("has_payment")).count(),
    "purchases": df.filter("has_payment").count(),
}
invalid = {
    "IP 999.999.999.999": df.filter(F.col("ip_address") == "999.999.999.999").count(),
    "access point unknown": df.filter(F.col("access_point") == "unknown").count(),
    "malformed e-mail (#)": df.filter(F.col("email").isNotNull() & ~F.col("email").contains("@")).count(),
    "gender X": df.filter(F.col("gender") == "X").count(),
    "invalid course": df.filter(F.col("product_name") == INVALID_COURSE).count(),
    "payment method -----": df.filter(F.col("payment_method") == INVALID_PAYMENT_METHOD).count(),
    "amount 0.00": sales.filter(F.col("amount_d") == 0).count(),
    "purchase without discount": sales.filter(F.col("discount").isNull()).count(),
}
print(journey)
print(invalid)
check(all(count > 0 for count in journey.values()), "every stage of the customer journey is present")
check(all(count > 0 for count in invalid.values()), "every intentional data quality problem is present")
check(invalid["amount 0.00"] == sales.filter(F.col("product_name") == INVALID_COURSE).count(),
      "zero amounts come only from the invalid course, which has no price")

files = spark.read.option("header", True).csv(FILES_PATH)
file_price_map = F.create_map(*[x for name, price in COURSE_PRICES.items() for x in (F.lit(name), F.lit(f"$ {price:.2f}"))])
check(files.filter(F.col("price") != file_price_map[F.col("course")]).count() == 0,
      "corporate prices correspond to their courses")
expected_discount = (F.when(F.col("company_name").isin("Company A", "Company G", "Company H"), "5%")
                     .when(F.col("company_name").isin("Company F", "Company D", "Company E"), "10%").otherwise("15%"))
check(files.filter(F.col("discount") != expected_discount).count() == 0, "corporate discount rules are preserved")

# COMMAND ----------

# MAGIC %md ## Test 7 — CDC behavior

# COMMAND ----------

def cdc_rows():
    return (spark.read.option("header", True).csv(DATABASE_PATH)
            .withColumn("ts", F.to_timestamp("change_timestamp")).orderBy("ts").collect())


generate_database_data("initial setup")
generate_database_data("initial setup")  # a second call must write nothing
check(len(cdc_rows()) == 3, "the initial setup writes the three courses once")
generate_database_data("update row")
generate_database_data("delete row")
generate_database_data("update row")      # the course was deleted: nothing is written
rows = cdc_rows()
first_uuid = _course_uuid(COURSES[0][0])

check([r.change_type for r in rows] == ["insert", "insert", "insert", "update", "delete"],
      "the operations produce insert, update, and delete records, in order")
check({r.course_uuid for r in rows} == {_course_uuid(name) for name, _, _ in COURSES},
      "course identifiers are stable: md5 of the course name")
check(rows[3].course_uuid == first_uuid and rows[4].course_uuid == first_uuid,
      "the update and the delete reference an existing course")
check(rows[3].course_value == "147.00", "the update changes the price to 147.00")
check(rows[2].ts < rows[3].ts < rows[4].ts, "change timestamps are strictly ordered across operations")
check(all(re.match(TIMESTAMP_PATTERN, r.change_timestamp) for r in rows), "change timestamps are ISO 8601 in UTC")
check(len(dbutils.fs.ls(DATABASE_PATH)) == 3, "each operation wrote a new file (insert, update, delete)")

# COMMAND ----------

# MAGIC %md ## Test 8 — Failure recovery

# COMMAND ----------

# 8a. The files of a batch were published, but the state was not saved.
saved_state = _read_state(API_STATE_FILE)
lost = generate_api_data(300, run_as_batch=True)
_write_state(API_STATE_FILE, saved_state)          # simulate the interruption: the state goes back
after = generate_api_data(300, run_as_batch=True)
check(after["first_access_id"] == lost["last_access_id"] + 1,
      "8a: published access IDs are not generated again when the state was not saved")
check(_from_iso(after["first_access_date"]) > _from_iso(lost["last_access_date"]),
      "8a: the dates continue after the batch that was not recorded")

# 8b. The execution stopped while moving the files of a batch (1,000 rows = 3 files of up to 400 rows).
saved_state = _read_state(API_STATE_FILE)
partial = generate_api_data(1000, run_as_batch=True)
prefix = f"api_access_{partial['first_access_id']:012d}_{partial['last_access_id']:012d}"
for part in ["00001", "00002"]:                    # put two files back in staging, with Spark names
    dbutils.fs.mv(f"{STREAM_PATH}/{prefix}_part{part}.json",
                  f"{STAGING_PATH}/{prefix}/part-{part}-simulated-c000.json")
_write_state(API_STATE_FILE, saved_state)
resumed = generate_api_data(100, run_as_batch=True)
check(len([n for n in _list_names(STREAM_PATH) if n.startswith(prefix)]) == 3,
      "8b: the files of the interrupted batch were published by the next execution")
check(resumed["first_access_id"] == partial["last_access_id"] + 1, "8b: the next batch continues after it")

# 8c. The execution stopped while Spark was writing: nothing was published.
state = _read_state(API_STATE_FILE)
next_id = state["last_access_id"] + 1
dbutils.fs.put(f"{STAGING_PATH}/api_access_{next_id:012d}_{next_id + 99:012d}/part-00000-incomplete-c000.json",
               "{\"incomplete\": ", overwrite=True)
retried = generate_api_data(100, run_as_batch=True)
check(retried["first_access_id"] == next_id, "8c: an unpublished batch is discarded and its IDs are reused, without gaps")

df = api_flat()
check(df.count() == df.select("access_id").distinct().count(), "no duplicate access IDs after the recovery tests")
check(df.agg(F.max("access_id")).first()[0] == df.count(), "access IDs remain sequential, without gaps")
check(not [n for n in _list_names(STAGING_PATH)], "no staging folder was left behind")

# COMMAND ----------

# MAGIC %md ## Test 9 — Environment idempotency

# COMMAND ----------

def snapshot():
    landing = {f"{folder}/{f.name}": (f.size, f.modificationTime)
               for folder in [STREAM_PATH, FILES_PATH, DATABASE_PATH] for f in dbutils.fs.ls(folder)}
    dim_date = spark.sql("SELECT count(*), min(sk_date), max(sk_date), sum(hash(sk_date, full_date)) "
                         "FROM workspace.gold.dim_date").first()
    return landing, _read_state(API_STATE_FILE), tuple(dim_date)


before = snapshot()
create_environment()
create_environment()
after = snapshot()
check(after[0] == before[0], "source files are preserved")
check(after[1] == before[1], "the generator state is preserved")
check(after[2] == before[2], "the date dimension rows and their sk_date are preserved")
latest = _from_iso(_read_state(API_STATE_FILE)["last_access_date"]).date()
check(spark.sql(f"SELECT count(*) FROM workspace.gold.dim_date WHERE full_date = '{latest}'").first()[0] == 1,
      "the date dimension covers the latest generated access")

# COMMAND ----------

# MAGIC %md ## Samples and cleanup

# COMMAND ----------

display(spark.read.text(STREAM_PATH).limit(10))
display(spark.read.option("header", True).csv(FILES_PATH).limit(5))
display(spark.read.option("header", True).csv(DATABASE_PATH))

# COMMAND ----------

spark.sql("DROP VOLUME IF EXISTS workspace.bronze.landing_validation")
print("All tests passed. Validation volume dropped.")
