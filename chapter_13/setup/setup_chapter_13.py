# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %pip install dbldatagen

# COMMAND ----------

# MAGIC %md
# MAGIC # Chapter 13 — Setup of Data's Light Academy
# MAGIC
# MAGIC This notebook simulates the three source systems of the academy and prepares the Unity Catalog environment:
# MAGIC
# MAGIC | Function | Source system | Landing folder | Format |
# MAGIC |---|---|---|---|
# MAGIC | `generate_api_data(number_rows, run_as_batch=True)` | Streaming API of the sales page | `landing/stream/` | JSON |
# MAGIC | `generate_database_data(type_of_data)` | CDC of the course database | `landing/database/` | CSV |
# MAGIC | `generate_files_data(number_rows)` | Corporate purchases | `landing/files/` | CSV |
# MAGIC
# MAGIC Every call writes **new** files and never overwrites the files of a previous call, so Auto Loader ingests each
# MAGIC call incrementally. The raw data keeps the problems the Silver Layer must handle on purpose: invalid IP addresses,
# MAGIC unknown access points, malformed e-mails, an invalid course, an invalid payment method, zero amounts, prices and
# MAGIC discounts written as text, and nested structures that may be empty.
# MAGIC
# MAGIC **Incremental API data.** Each access has an `access_id` that is unique across all executions, and each execution
# MAGIC continues the history on the day after the last access generated before it. The progress is saved in
# MAGIC `landing/_generator_state/`, a folder the pipeline never reads, so it survives notebook, interpreter, and cluster
# MAGIC restarts. Only `cleanup_chapter_13()` resets it.
# MAGIC
# MAGIC **One generator at a time.** The generators assume that a single notebook writes to the landing volume at a time.
# MAGIC Two notebooks calling `generate_api_data` at the same moment would read the same state and generate the same
# MAGIC access IDs. Inside one session, a batch call is refused while the continuous stream of `generate_api_data` is active.

# COMMAND ----------

import contextlib
import hashlib
import io
import json
import math
import re
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import dbldatagen as dg
from pyspark.sql import functions as F
from pyspark.sql.types import (DecimalType, LongType, StringType, StructField, StructType, TimestampType)

# All timestamps are generated and written in UTC, so the files carry ISO 8601 values that end in "Z".
spark.conf.set("spark.sql.session.timeZone", "UTC")


def use_landing_path(landing_path: str):
    """Points the generators to a landing folder. The notebook uses the landing volume of the chapter;
    the validation notebook calls this function to run its tests in a separate volume."""
    global LANDING_PATH, STREAM_PATH, DATABASE_PATH, FILES_PATH, STATE_PATH, STAGING_PATH
    LANDING_PATH = landing_path
    STREAM_PATH = f"{landing_path}/stream"            # API accesses (JSON)
    DATABASE_PATH = f"{landing_path}/database"        # CDC records of the course database (CSV)
    FILES_PATH = f"{landing_path}/files"              # corporate purchases (CSV)
    STATE_PATH = f"{landing_path}/_generator_state"   # generator metadata: never read by the pipeline
    STAGING_PATH = f"{STATE_PATH}/staging"            # where Spark writes the files before they are published


use_landing_path("/Volumes/workspace/bronze/landing")

# The single course catalog of Data's Light Academy, shared by the three sources: name, level, and price in US dollars.
COURSES = [
    ("Building a Data Lakehouse with SQL and Lakeflow", "beginner", Decimal("247.00")),
    ("Mastering SQL on Databricks", "intermediate", Decimal("997.00")),
    ("Data Heroes Program", "advanced", Decimal("2497.00")),
]
INVALID_COURSE = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"

COUNTRIES = ["United States", "Brazil", "India", "United Kingdom", "Germany", "France", "Spain", "Canada",
             "Australia", "Mexico", "Argentina", "Colombia", "Portugal", "Italy", "Netherlands", "Sweden",
             "Japan", "South Korea", "South Africa", "Nigeria"]
PROFESSIONS = ["Data Engineer", "Data Architect", "Data Analyst", "BI Analyst", "Data Scientist",
               "Business Analyst", "ETL Developer", "Systems Developer"]
AGES = list(range(18, 51))
VALID_PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "apple_pay", "google_pay"]
INVALID_PAYMENT_METHOD = "-----"

# The simulated history of the API starts on this day, and two consecutive accesses are this many seconds apart.
API_FIRST_ACCESS_DATE = "2024-06-01"
API_EVENT_INTERVAL_SECONDS = 15
API_ROWS_PER_FILE = 100_000
API_QUERY_NAME = "generate_api_data"
API_STATE_FILE = "api_state.json"
API_FILE_PATTERN = re.compile(r"^api_access_(\d{12})_(\d{12})_part\d+\.json$")

# The corporate purchases are spread over this period.
FILES_FIRST_SALE_DATE = "2024-06-01"
FILES_LAST_SALE_DATE = "2025-12-31"

# The first period covered by the date dimension. generate_api_data extends it when the accesses go beyond it.
DIM_DATE_FIRST_DATE = "2024-06-01"
DIM_DATE_LAST_DATE = "2026-12-31"

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"

# COMMAND ----------

# Helpers shared by the generators: prices, files, state, and timestamps.

def _price_text(price: Decimal) -> str:
    """The price as the sources write it, as text: '$ 247.00'."""
    return f"$ {price:.2f}"


def _price_text_case(column: str) -> str:
    """SQL CASE that returns the price of the course as text ('$ 0.00' for an unknown course)."""
    whens = " ".join(f"when {column} = '{name}' then '{_price_text(price)}'" for name, _, price in COURSES)
    return f"case {whens} else '{_price_text(Decimal('0'))}' end"


def _course_value_case(column: str) -> str:
    """SQL CASE that returns the numeric price of the course (0.00 for an unknown course)."""
    whens = " ".join(f"when {column} = '{name}' then {price}" for name, _, price in COURSES)
    return f"cast(case {whens} else 0 end as decimal(9,2))"


def _path_exists(path: str) -> bool:
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:  # dbutils raises an error when the path does not exist
        return False


def _list_names(path: str) -> list:
    """The names of the entries of a folder, without the trailing '/' of subfolders ([] if it does not exist)."""
    return [f.name.rstrip("/") for f in dbutils.fs.ls(path)] if _path_exists(path) else []


def _read_state(file_name: str):
    path = f"{STATE_PATH}/{file_name}"
    return json.loads(dbutils.fs.head(path, 1024 * 1024)) if _path_exists(path) else None


def _write_state(file_name: str, state: dict):
    with contextlib.redirect_stdout(io.StringIO()):  # dbutils.fs.put prints "Wrote N bytes."
        dbutils.fs.put(f"{STATE_PATH}/{file_name}", json.dumps(state, indent=2), overwrite=True)


def _to_iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _from_iso(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _publish(staging_dir: str, target_dir: str, file_prefix: str, extension: str) -> int:
    """Moves the data files Spark wrote to staging_dir into target_dir as {file_prefix}_partNNNNN.{extension}.

    Spark writes a folder with its own marker files (_SUCCESS, _committed_..., _started_...). Writing to a staging
    folder first and moving only the data files means the landing folder receives complete files with meaningful
    names. Each file keeps the number of its Spark partition, so the call can be repeated after an interruption:
    the files already moved are no longer in staging_dir, and the remaining ones get their expected names."""
    dbutils.fs.mkdirs(target_dir)
    parts = sorted(n for n in _list_names(staging_dir) if n.startswith("part-") and n.endswith(f".{extension}"))
    for name in parts:
        target = f"{target_dir}/{file_prefix}_part{name.split('-')[1]}.{extension}"
        if _path_exists(target):  # copied before an interruption, but not yet removed from staging
            dbutils.fs.rm(f"{staging_dir}/{name}")
        else:
            dbutils.fs.mv(f"{staging_dir}/{name}", target)
    return len(parts)


def _discard_staging(prefix: str):
    """Removes the staging folders an interrupted call left behind. Their files were never published."""
    for name in _list_names(STAGING_PATH):
        if name.startswith(prefix):
            dbutils.fs.rm(f"{STAGING_PATH}/{name}", recurse=True)

# COMMAND ----------

# The state of the API generator.
#
# landing/_generator_state/api_state.json keeps the last access_id and the last access_date generated. A batch is
# written in three steps: Spark writes it to a staging folder, its files are moved to landing/stream, and the state
# is saved. Each file published carries the range of its access IDs in its name, for example
# api_access_000000001001_000000001500_part00000.json. That name is the safety net of the state: if an execution
# stops after publishing its files but before saving the state, the next one finds the range in the file names and
# never generates those access IDs again.

def _published_api_batches() -> set:
    """The (first_access_id, last_access_id) of each batch published in landing/stream, read from the file names."""
    batches, unknown_files = set(), []
    for name in _list_names(STREAM_PATH):
        match = API_FILE_PATTERN.match(name)
        if match:
            batches.add((int(match.group(1)), int(match.group(2))))
        elif not name.startswith(("_", ".")):
            unknown_files.append(name)
    if unknown_files:
        raise RuntimeError(
            f"{STREAM_PATH} holds files that were not written by this version of the setup, such as "
            f"{unknown_files[0]}. Run cleanup_chapter_13() and create_environment() before generating API data.")
    return batches


def _batch_prefix(first_access_id: int, last_access_id: int) -> str:
    return f"api_access_{first_access_id:012d}_{last_access_id:012d}"


def _recover_api_staging():
    """Completes or discards the API batch an interrupted execution left in the staging folder.

    - None of its files reached landing/stream: the batch never became visible, so its folder is discarded and
      the next batch generates the same access IDs again.
    - Some of its files reached landing/stream: Spark had finished writing it, so the remaining files are published."""
    published = {_batch_prefix(first, last) for first, last in _published_api_batches()}
    for name in _list_names(STAGING_PATH):
        if not name.startswith("api_access_"):
            continue
        staging_dir = f"{STAGING_PATH}/{name}"
        if name in published:
            moved = _publish(staging_dir, STREAM_PATH, name, "json")
            print(f"Interrupted batch {name} completed: {moved} remaining file(s) published.")
        else:
            print(f"Interrupted batch {name} discarded: none of its files had been published.")
        dbutils.fs.rm(staging_dir, recurse=True)


def _load_api_state():
    """Reads the state of the API generator, reconciled with the files already published (None before the first batch)."""
    _recover_api_staging()
    state = _read_state(API_STATE_FILE)
    batches = _published_api_batches()
    if batches:
        first_id, last_id = max(batches, key=lambda batch: batch[1])
        if state is None or state["last_access_id"] < last_id:
            # The files of this batch were published, but its state was not saved: rebuild the state from the files.
            last_access_date = (spark.read.schema("access_date STRING")
                                .json(f"{STREAM_PATH}/{_batch_prefix(first_id, last_id)}_part*.json")
                                .agg(F.max("access_date")).first()[0])
            state = {"last_access_id": last_id, "last_access_date": last_access_date,
                     "stream_run": None, "updated_at": _to_iso(datetime.now(timezone.utc))}
            _write_state(API_STATE_FILE, state)
            print(f"State rebuilt from the published files: last access_id {last_id}.")
    return state

# COMMAND ----------

def _build_api_data(first_access_id: int, number_rows: int, first_access_date: datetime):
    """The dbldatagen specification of the API accesses: a bounded DataFrame of exactly number_rows accesses,
    with access_id from first_access_id and access_date from first_access_date, both always increasing.

    The payload follows the journey of the visitor on the sales page:
    - anonymous (70%): the payload is empty;
    - identified (20%): only user_info;
    - product interaction (2%): user_info and product_info, without a payment;
    - purchase (8%): user_info, product_info, and payment_info.

    A share of the records carries invalid values on purpose: the IP 999.999.999.999, the access point 'unknown',
    e-mails with '#' instead of '@', the gender 'X', the course 'xxxx…' (which has no price, so its amount is 0.00),
    and the payment method '-----'."""
    interval_ms = API_EVENT_INTERVAL_SECONDS * 1000
    first_access_ms = int(first_access_date.timestamp() * 1000)

    courses = [name for name, _, _ in COURSES] + [INVALID_COURSE]
    course_weights = [30, 21, 45, 4]
    journey_stages = ["anonymous", "identified", "product_interaction", "purchase"]
    journey_stage_weights = [70, 20, 2, 8]
    email_providers = ["@gmail.com", "@hotmail.com", "@outlook.com", "@yahoo.com", "#yahoo.com", "#google.com"]
    email_weights = [39, 29, 19, 9, 2, 2]
    genders = ["M", "F", "X"]
    gender_weights = [49, 49, 2]
    access_points = ["iphone", "android", "chrome", "safari", "firefox", "unknown"]
    access_point_weights = [30, 20, 20, 10, 15, 5]
    payment_methods = VALID_PAYMENT_METHODS + [INVALID_PAYMENT_METHOD]
    payment_method_weights = [53, 15, 12, 8, 9, 3]
    # 70% of the purchases have no discount; the others get 5%, 10%, or 15% in the proportion 50:35:15.
    discount_rates = ["none", "0.05", "0.10", "0.15"]
    discount_weights = [140, 30, 21, 9]
    installments = [1, 2, 3, 10, 12]
    installment_weights = [20, 15, 5, 30, 30]

    user_info_type = StructType([
        StructField("name", StringType()),
        StructField("age", StringType()),
        StructField("gender", StringType()),
        StructField("email", StringType()),
        StructField("profession", StringType()),
        StructField("country", StringType()),
    ])
    product_info_type = StructType([
        StructField("product_name", StringType()),
        StructField("price", StringType()),
    ])
    payment_info_type = StructType([
        StructField("discount", DecimalType(9, 2)),
        StructField("amount", DecimalType(9, 2)),
        StructField("payment_method", StringType()),
        StructField("installments", LongType()),
        StructField("installment_amount", DecimalType(9, 2)),
    ])

    spec = (
        # startingId and seedColumnName make dbldatagen generate access_id itself, from first_access_id onward.
        # randomSeed=-1 asks for unseeded random values: each column draws its own values, and each batch draws
        # new ones, instead of repeating the same sequence in every execution.
        dg.DataGenerator(spark, name="api_data", rows=number_rows, startingId=first_access_id,
                         seedColumnName="access_id", partitions=max(1, math.ceil(number_rows / API_ROWS_PER_FILE)),
                         randomSeedMethod="fixed", randomSeed=-1)
        .withIdOutput()
        .withColumn("access_date", TimestampType(),
                    expr=f"timestamp_millis({first_access_ms} + (access_id - {first_access_id}) * {interval_ms})",
                    baseColumn="access_id")
        .withColumn("ip_address", StringType(),
                    expr="""case
                        when rand() <= 0.01 then '999.999.999.999'
                        else format_string('%d.%d.%d.%d', int(rand() * 255), int(rand() * 255), int(rand() * 255), int(rand() * 255))
                    end""",
                    baseColumn="access_id")
        .withColumn("access_point", StringType(), values=access_points, weights=access_point_weights, random=True)
        .withColumn("journey_stage", StringType(), omit=True, values=journey_stages, weights=journey_stage_weights,
                    random=True)
        .withColumn("user_code", StringType(), omit=True,
                    expr="substr(md5(concat(cast(rand() as string), cast(access_id as string))), 1, 10)",
                    baseColumn="access_id")
        .withColumn("email_provider", StringType(), omit=True, values=email_providers, weights=email_weights,
                    random=True)
        .withColumn("gender", StringType(), omit=True, values=genders, weights=gender_weights, random=True)
        .withColumn("profession", StringType(), omit=True, values=PROFESSIONS, random=True)
        .withColumn("age", StringType(), omit=True, values=AGES, random=True)
        .withColumn("country", StringType(), omit=True, values=COUNTRIES, random=True)
        .withColumn("product_name", StringType(), omit=True, values=courses, weights=course_weights, random=True)
        # The price comes from the course catalog: the text for the payload, the number for the amounts.
        .withColumn("price", StringType(), omit=True, expr=_price_text_case("product_name"),
                    baseColumn="product_name")
        .withColumn("course_value", DecimalType(9, 2), omit=True, expr=_course_value_case("product_name"),
                    baseColumn="product_name")
        .withColumn("discount_rate", StringType(), omit=True, values=discount_rates, weights=discount_weights,
                    random=True)
        .withColumn("discount", DecimalType(9, 2), omit=True,
                    expr="cast(nullif(discount_rate, 'none') as decimal(9,2))", baseColumn="discount_rate")
        .withColumn("discount_amount", DecimalType(9, 2), omit=True,
                    expr="cast(course_value * coalesce(discount, 0) as decimal(9,2))",
                    baseColumn=["course_value", "discount"])
        .withColumn("amount", DecimalType(9, 2), omit=True,
                    expr="cast(course_value - discount_amount as decimal(9,2))",
                    baseColumn=["course_value", "discount_amount"])
        .withColumn("payment_method", StringType(), omit=True, values=payment_methods,
                    weights=payment_method_weights, random=True)
        .withColumn("base_installments", LongType(), omit=True, values=installments, weights=installment_weights,
                    random=True)
        # Only credit card payments can be split into installments.
        .withColumn("installments", LongType(), omit=True,
                    expr="cast(case when payment_method = 'credit_card' then base_installments else 1 end as bigint)",
                    baseColumn=["payment_method", "base_installments"])
        .withColumn("installment_amount", DecimalType(9, 2), omit=True,
                    expr="cast(amount / installments as decimal(9,2))",
                    baseColumn=["amount", "installments"])
        .withColumn("user_info", user_info_type, omit=True,
                    expr="""case when journey_stage != 'anonymous' then named_struct(
                        'name', concat('User ', user_code), 'age', age, 'gender', gender,
                        'email', concat('user_', user_code, email_provider), 'profession', profession,
                        'country', country) end""",
                    baseColumn=["journey_stage", "user_code", "age", "gender", "email_provider", "profession",
                                "country"])
        .withColumn("product_info", product_info_type, omit=True,
                    expr="""case when journey_stage in ('product_interaction', 'purchase')
                        then named_struct('product_name', product_name, 'price', price) end""",
                    baseColumn=["journey_stage", "product_name", "price"])
        .withColumn("payment_info", payment_info_type, omit=True,
                    expr="""case when journey_stage = 'purchase' then named_struct(
                        'discount', discount, 'amount', amount, 'payment_method', payment_method,
                        'installments', installments, 'installment_amount', installment_amount) end""",
                    baseColumn=["journey_stage", "discount", "amount", "payment_method", "installments",
                                "installment_amount"])
        .withColumn("payload",
                    StructType([
                        StructField("user_info", user_info_type),
                        StructField("product_info", product_info_type),
                        StructField("payment_info", payment_info_type),
                    ]),
                    expr="named_struct('user_info', user_info, 'product_info', product_info, 'payment_info', payment_info)",
                    baseColumn=["user_info", "product_info", "payment_info"])
    )
    return spec.build().select("access_id", "access_date", "ip_address", "access_point", "payload")


def _write_api_batch(number_rows: int, stream_run: str = None) -> dict:
    """Generates, publishes, and records one batch of exactly number_rows API accesses.

    The batch starts at the access_id after the last one generated, and on the day after the last access_date:
    each execution adds the accesses of the following day(s) to the history. The micro-batches of one continuous
    stream (stream_run) continue right after the previous micro-batch instead."""
    state = _load_api_state()
    if state is None:
        first_access_id = 1
        first_access_date = datetime.fromisoformat(API_FIRST_ACCESS_DATE).replace(tzinfo=timezone.utc)
    else:
        first_access_id = state["last_access_id"] + 1
        previous_date = _from_iso(state["last_access_date"])
        if stream_run is not None and state.get("stream_run") == stream_run:
            first_access_date = previous_date + timedelta(seconds=API_EVENT_INTERVAL_SECONDS)
        else:
            next_day = previous_date.date() + timedelta(days=1)
            first_access_date = datetime(next_day.year, next_day.month, next_day.day, tzinfo=timezone.utc)

    last_access_id = first_access_id + number_rows - 1
    last_access_date = first_access_date + timedelta(seconds=API_EVENT_INTERVAL_SECONDS * (number_rows - 1))
    prefix = _batch_prefix(first_access_id, last_access_id)
    staging_dir = f"{STAGING_PATH}/{prefix}"

    # 1. Spark writes the batch to the staging folder.
    (_build_api_data(first_access_id, number_rows, first_access_date)
        .write.format("json").mode("overwrite")
        .option("timestampFormat", TIMESTAMP_FORMAT)
        .save(staging_dir))
    # 2. Its files are published to landing/stream, where Auto Loader finds them.
    files = _publish(staging_dir, STREAM_PATH, prefix, "json")
    # 3. The state is saved, and the staging folder is removed.
    _write_state(API_STATE_FILE, {
        "last_access_id": last_access_id,
        "last_access_date": _to_iso(last_access_date),
        "stream_run": stream_run,
        "updated_at": _to_iso(datetime.now(timezone.utc)),
    })
    dbutils.fs.rm(staging_dir, recurse=True)
    _ensure_dim_date_covers(last_access_date.date())

    return {"first_access_id": first_access_id, "last_access_id": last_access_id,
            "first_access_date": _to_iso(first_access_date), "last_access_date": _to_iso(last_access_date),
            "files": files}


def _active_api_stream():
    return next((query for query in spark.streams.active if query.name == API_QUERY_NAME), None)


def stop_api_stream():
    """Stops the continuous stream started by generate_api_data(..., run_as_batch=False), if it is active."""
    query = _active_api_stream()
    if query is not None:
        query.stop()
        print(f"Streaming query '{API_QUERY_NAME}' stopped.")


def generate_api_data(number_rows: int, run_as_batch: bool = True):
    """Simulates the streaming API of the sales page: writes the accesses as JSON files to landing/stream.

    run_as_batch=True: writes exactly number_rows new accesses and stops. This is the mode for the Free Edition.
    run_as_batch=False: starts a continuous stream that writes about number_rows accesses per second until
    stop_api_stream() is called. It needs compute that keeps a streaming query running (not the Free Edition).
    Both modes share the same state, so their access IDs and dates never overlap."""
    if not isinstance(number_rows, int) or number_rows < 1:
        raise ValueError(f"number_rows must be a positive integer, got {number_rows!r}")
    if _active_api_stream() is not None:
        raise RuntimeError(f"The streaming query '{API_QUERY_NAME}' is active. Call stop_api_stream() first.")

    if run_as_batch:
        batch = _write_api_batch(number_rows)
        print(f"{number_rows} accesses written to '{STREAM_PATH}': access_id {batch['first_access_id']} to "
              f"{batch['last_access_id']}, from {batch['first_access_date']} to {batch['last_access_date']}.")
        return batch

    # The rate source only sets the pace: each micro-batch asks for as many accesses as the rows it received, and
    # _write_api_batch generates them from the state, exactly as in batch mode. The checkpoint is recreated on each
    # start, so the rate source does not try to catch up on the time the stream was stopped.
    checkpoint = f"{STATE_PATH}/_checkpoint_api_stream"
    dbutils.fs.rm(checkpoint, recurse=True)
    stream_run = uuid.uuid4().hex

    def write_micro_batch(ticks_df, batch_id):
        rows = ticks_df.count()
        if rows > 0:
            _write_api_batch(rows, stream_run=stream_run)

    query = (
        spark.readStream.format("rate").option("rowsPerSecond", number_rows).load()
        .writeStream
        .queryName(API_QUERY_NAME)
        .option("checkpointLocation", checkpoint)
        .foreachBatch(write_micro_batch)
        .start()
    )
    print(f"Streaming query '{query.name}' is writing about {number_rows} accesses per second to '{STREAM_PATH}'. "
          f"Call stop_api_stream() to stop it.")
    return query

# COMMAND ----------

FILES_COLUMNS = ["sale_date", "company_name", "gender", "employee_name", "employee_email", "profession", "age",
                 "country", "course", "price", "discount"]


def generate_files_data(number_rows: int):
    """Simulates the files of the companies: writes one new CSV file per call to landing/files, with exactly
    number_rows rows, one per employee enrolled in a course. The price and the discount are text, such as
    '$ 247.00' and '15%', as the companies write them."""
    if not isinstance(number_rows, int) or number_rows < 1:
        raise ValueError(f"number_rows must be a positive integer, got {number_rows!r}")

    courses = [name for name, _, _ in COURSES]
    companies = ["Company A", "Company B", "Company C", "Company D", "Company E", "Company F", "Company G",
                 "Company H", "Company I", "Company J", "Company L", "Company M", "Company N"]
    company_weights = [30, 5, 3, 2, 10, 1, 5, 15, 1, 8, 5, 12, 7]
    sale_days = (date.fromisoformat(FILES_LAST_SALE_DATE) - date.fromisoformat(FILES_FIRST_SALE_DATE)).days + 1

    spec = (
        dg.DataGenerator(spark, name="file_data", rows=number_rows, partitions=8,
                         randomSeedMethod="fixed", randomSeed=-1)
        .withColumn("sale_date", "date",
                    expr=f"date_add(date'{FILES_FIRST_SALE_DATE}', cast(floor(rand() * {sale_days}) as int))")
        .withColumn("company_name", StringType(), values=companies, weights=company_weights, random=True)
        .withColumn("gender", StringType(), values=["M", "F"], random=True)
        .withColumn("employee_code", StringType(), omit=True,
                    expr="substr(md5(concat(cast(rand() as string), cast(id as string))), 1, 10)")
        .withColumn("employee_name", StringType(), expr="concat('Employee ', employee_code)",
                    baseColumn="employee_code")
        .withColumn("employee_email", StringType(),
                    expr="concat('employee_', employee_code, '@', replace(lower(company_name), ' ', ''), '.com')",
                    baseColumn=["employee_code", "company_name"])
        .withColumn("profession", StringType(), values=PROFESSIONS, random=True)
        .withColumn("age", StringType(), values=AGES, random=True)
        .withColumn("country", StringType(), values=COUNTRIES, random=True)
        .withColumn("course", StringType(), values=courses, random=True)
        .withColumn("price", StringType(), expr=_price_text_case("course"), baseColumn="course")
        .withColumn("discount", StringType(),
                    expr="""case
                        when company_name in ('Company A', 'Company G', 'Company H') then '5%'
                        when company_name in ('Company F', 'Company D', 'Company E') then '10%'
                        else '15%' end""",
                    baseColumn="company_name")
    )

    _discard_staging("corporate_sales_")
    name = f"corporate_sales_{datetime.now(timezone.utc):%Y%m%d%H%M%S}_{uuid.uuid4().hex[:8]}"
    staging_dir = f"{STAGING_PATH}/{name}"
    (spec.build().select(*FILES_COLUMNS)
        .coalesce(1)
        .write.format("csv").mode("overwrite").option("header", True).option("sep", ",")
        .save(staging_dir))
    _publish(staging_dir, FILES_PATH, name, "csv")
    dbutils.fs.rm(staging_dir, recurse=True)
    print(f"A CSV file with {number_rows} rows was written to '{FILES_PATH}' ({name}_part00000.csv).")

# COMMAND ----------

CDC_SCHEMA = StructType([
    StructField("course_uuid", StringType()),
    StructField("course_name", StringType()),
    StructField("course_level", StringType()),
    StructField("course_value", DecimalType(9, 2)),
    StructField("change_type", StringType()),
    StructField("change_timestamp", TimestampType()),
])
UPDATED_COURSE_VALUE = Decimal("147.00")


def _course_uuid(course_name: str) -> str:
    """The key of a course: the MD5 of its name, the same value md5(course_name) returns in SQL, which the
    Silver Layer computes for the courses of the API and of the files."""
    return hashlib.md5(course_name.encode("utf-8")).hexdigest()


def _cdc_history():
    """All the change records already written to landing/database, oldest first ([] before the initial setup).
    The history itself is the state of the course database, so no separate state file is needed."""
    if not any(name.endswith(".csv") for name in _list_names(DATABASE_PATH)):
        return []
    return (spark.read.schema(CDC_SCHEMA).option("header", True).option("timestampFormat", TIMESTAMP_FORMAT)
            .csv(DATABASE_PATH)
            .withColumn("change_timestamp_iso", F.date_format("change_timestamp", TIMESTAMP_FORMAT))
            .orderBy("change_timestamp").collect())


def generate_database_data(type_of_data: str = "initial setup"):
    """Simulates the CDC process of the course database: writes a new CSV file of change records to landing/database.

    'initial setup' inserts the three courses. It runs once: when the history already exists, nothing is written.
    'update row'    changes the price of the first course to 147.00.
    'delete row'    deletes the first course.
    The course_uuid of a course never changes, and each change has a later change_timestamp than the previous one.
    To start the history from scratch, run cleanup_chapter_13() and create_environment()."""
    if type_of_data not in ("initial setup", "update row", "delete row"):
        raise ValueError(f"type_of_data must be 'initial setup', 'update row' or 'delete row', got {type_of_data!r}")

    _discard_staging("course_changes_")
    history = _cdc_history()
    # Each change happens at least one second after the previous one, so SEQUENCE BY always orders them correctly.
    now = datetime.now(timezone.utc)
    change_timestamp = now.replace(microsecond=now.microsecond // 1000 * 1000)
    if history:
        change_timestamp = max(change_timestamp, _from_iso(history[-1].change_timestamp_iso) + timedelta(seconds=1))

    if type_of_data == "initial setup":
        if history:
            print(f"The course database was already initialized ({len(history)} change records): nothing was written.")
            return
        change_type = "insert"
        rows = [(_course_uuid(name), name, level, price, change_type, change_timestamp)
                for name, level, price in COURSES]
    else:
        if not history:
            raise RuntimeError("Run generate_database_data('initial setup') before updating or deleting a course.")
        first_uuid = _course_uuid(COURSES[0][0])
        current = [row for row in history if row.course_uuid == first_uuid][-1]
        if current.change_type == "delete":
            print(f"The course '{current.course_name}' was already deleted: nothing was written.")
            return
        change_type = "update" if type_of_data == "update row" else "delete"
        value = UPDATED_COURSE_VALUE if change_type == "update" else current.course_value
        rows = [(first_uuid, current.course_name, current.course_level, value, change_type, change_timestamp)]

    name = f"course_changes_{change_timestamp:%Y%m%d%H%M%S}_{change_type}"
    staging_dir = f"{STAGING_PATH}/{name}"
    (spark.createDataFrame(rows, CDC_SCHEMA)
        .coalesce(1)
        .write.format("csv").mode("overwrite").option("header", True).option("sep", ",")
        .option("timestampFormat", TIMESTAMP_FORMAT)
        .save(staging_dir))
    _publish(staging_dir, DATABASE_PATH, name, "csv")
    dbutils.fs.rm(staging_dir, recurse=True)
    print(f"The {type_of_data} change records were written to '{DATABASE_PATH}' ({name}_part00000.csv).")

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
DIM_DATE_CREATE_STATEMENT = """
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
"""

DIM_DATE_INSERT_STATEMENT = """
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
      sequence(to_date('{first_date}'), to_date('{last_date}'), INTERVAL 1 DAY)
    ) AS full_date
  )
"""


def _ensure_dim_date_covers(last_date: date):
    """Extends workspace.gold.dim_date up to December 31 of the year of last_date, when the generated accesses
    go beyond the calendar. Only new days are inserted: the existing rows, and their sk_date, never change."""
    if not spark.catalog.tableExists("workspace.gold.dim_date"):
        return
    current_last_date = spark.sql("SELECT max(full_date) FROM workspace.gold.dim_date").first()[0]
    if current_last_date is not None and current_last_date >= last_date:
        return
    first_date = current_last_date + timedelta(days=1) if current_last_date else date.fromisoformat(DIM_DATE_FIRST_DATE)
    new_last_date = date(last_date.year, 12, 31)
    spark.sql(DIM_DATE_INSERT_STATEMENT.format(first_date=first_date, last_date=new_last_date))
    print(f"workspace.gold.dim_date extended from {first_date} to {new_last_date}.")


def create_environment():
    """Creates the schemas, the landing volume and its folders, and the date dimension. It can run any number of
    times: it never removes source files, the generator state, or rows of the date dimension."""
    for statement in ENVIRONMENT_STATEMENTS:
        spark.sql(statement)
    for path in [STREAM_PATH, DATABASE_PATH, FILES_PATH, STATE_PATH]:
        dbutils.fs.mkdirs(path)
    if spark.catalog.tableExists("workspace.gold.dim_date"):
        print("workspace.gold.dim_date already exists: the calendar is created only once.")
    else:
        spark.sql(DIM_DATE_CREATE_STATEMENT)
        spark.sql(DIM_DATE_INSERT_STATEMENT.format(first_date=DIM_DATE_FIRST_DATE, last_date=DIM_DATE_LAST_DATE))
        print("workspace.gold.dim_date created.")
    print("Schemas workspace.bronze, workspace.silver, workspace.gold and volume workspace.bronze.landing are ready.")


def cleanup_chapter_13():
    """Drops the three schemas of the case, with their tables and the landing volume. The landing volume holds the
    generator state, so the next API batch starts again from access_id 1 and from API_FIRST_ACCESS_DATE.
    Delete academy_pipeline from the Jobs & Pipelines page first: deleting the pipeline does not drop the tables it maintains, and DROP SCHEMA ... CASCADE removes them."""
    stop_api_stream()
    for schema in ["gold", "silver", "bronze"]:
        spark.sql(f"DROP SCHEMA IF EXISTS workspace.{schema} CASCADE")
        print(f"schema workspace.{schema} dropped")

# COMMAND ----------

create_environment()
