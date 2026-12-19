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
# MAGIC **One business timeline.** The three sources tell one chronological story of the academy, which starts at
# MAGIC `SIMULATION_START_DATE`. The course database owns the catalog: the five products of Chapters 7 and 11 (`COURSES`)
# MAGIC are created at the start of the timeline, and every later price update or deletion takes effect at a moment of
# MAGIC that timeline, after every transaction already generated. A course can be sold only while it exists, and at the
# MAGIC price valid at the moment of the sale, so a change never rewrites a transaction that was generated before it.
# MAGIC
# MAGIC **The API sells what the catalog shows.** Before each batch, `generate_api_data` reads the course catalog once.
# MAGIC Before the Data's Light Academy Project pipeline has created `workspace.silver.tb_course`, it reads the change records the course database
# MAGIC wrote to `landing/database`; from then on, it reads `workspace.silver.tb_course`, the course table the Data's Light Academy Project pipeline
# MAGIC maintains with AUTO CDC. The prices of the new purchases always come from the catalog, never from `COURSES`, and
# MAGIC the batch starts after the latest course change the catalog shows. Once Silver exists, a change that
# MAGIC `generate_database_data` wrote but the Data's Light Academy Project pipeline has not processed yet stops the API with a message to run the
# MAGIC pipeline first, so the API never sells a course at a price that changed or a course that no longer exists. The
# MAGIC corporate files keep reading the change records of the course database, because their sales are dated in the past
# MAGIC and need the price history.
# MAGIC
# MAGIC **Execution sequence.** Running this setup ends with `cleanup_chapter_13()`: it drops the schemas of the case, so
# MAGIC every run of the chapter starts from scratch.
# MAGIC 1. `create_environment()`, `generate_database_data("initial setup")`, `generate_api_data(...)`, and
# MAGIC    `generate_files_data(...)`, then run the Data's Light Academy Project pipeline.
# MAGIC 2. For each catalog change: `generate_database_data("update row")` or `generate_database_data("delete row")`, run
# MAGIC    the Data's Light Academy Project pipeline, then generate new API data and run the Data's Light Academy Project pipeline again.
# MAGIC
# MAGIC **Five kinds of time.** The *business event time* is when a transaction happened (`access_date`, `sale_date`).
# MAGIC The *course effective time* is when a catalog change took effect (`change_timestamp`). The *file arrival time*
# MAGIC is when a file reaches the landing volume, the *pipeline processing time* is when the Data's Light Academy Project pipeline reads it
# MAGIC (`processing_time`, `load_date`), and the *system time* is the clock of the computer. The business rules use only
# MAGIC the first two; the generator never derives a business timestamp from the system clock.
# MAGIC
# MAGIC **Incremental API data.** Each access has an `access_id` that is unique across all executions, and each execution
# MAGIC continues the history on the day after the last access generated before it. The progress is saved in
# MAGIC `landing/_generator_state/`, a folder the pipeline never reads, so it survives notebook, interpreter, and cluster
# MAGIC restarts. Only `cleanup_chapter_13()`, which this setup runs at its end, resets it.
# MAGIC
# MAGIC **One generator at a time.** The generators assume that a single notebook writes to the landing volume at a time.
# MAGIC Two notebooks calling `generate_api_data` at the same moment would read the same state and generate the same
# MAGIC access IDs. Inside one session, a batch call is refused while the continuous stream of `generate_api_data` is active.

# COMMAND ----------

import contextlib
import io
import json
import math
import re
import uuid
from collections import namedtuple
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import dbldatagen as dg
from pyspark.sql import functions as F
from pyspark.sql.types import (DecimalType, DoubleType, LongType, StringType, StructField, StructType,
                               TimestampType)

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

# The product catalog of Data's Light Academy, shared by the three sources. It is the catalog of Chapters 7 and 11:
# the same names, levels, initial prices in US dollars, and product UUIDs (the MD5 of the name, as in Chapter 11).
# weight is the share of the sales of each product in Chapter 7. The tables of Chapter 13 call the products courses.
# COURSES defines the records of the initial setup of the course database and the weights of the products. It is
# never the source of a transaction price: the API reads its prices from the Silver catalog, and the corporate files
# from the change records of the course database.
Course = namedtuple("Course", ["uuid", "name", "level", "price", "weight"])
COURSES = [
    Course("029100343db8f4447c8a9fdfc68b8298", "Building a Data Lakehouse with SQL and SDP", "beginner",
           Decimal("99.90"), 25),
    Course("106070d4fc72670bf38e3df6db376b3a", "Mastering SQL on Databricks", "intermediate",
           Decimal("247.90"), 20),
    Course("103ca5e0132cde4675f7a3df412f7f6a", "Data Heroes Mentorship Program", "advanced",
           Decimal("997.90"), 15),
    Course("ebb32f8503e8c1c9307a85538c7a193e", "Book Club - Spark the Definitive Guide", "advanced",
           Decimal("297.90"), 25),
    Course("65fb2636ac2327050fba548d543e03b0", "Book Club - Delta Lake the Definitive Guide", "advanced",
           Decimal("297.90"), 15),
]
COURSES_BY_UUID = {course.uuid: course for course in COURSES}

# The changes of the course database, as in Chapter 11: 'update row' changes the price of the first product from
# 99.90 to 79.90, and 'delete row' deletes the Delta Lake book club.
PRICE_UPDATE = ("029100343db8f4447c8a9fdfc68b8298", Decimal("79.90"))
DELETED_COURSE_UUID = "65fb2636ac2327050fba548d543e03b0"

# The invalid course of the data quality exercises. It is not in the catalog, so it has no price ('$ 0.00').
# It goes to 4% of the API accesses that reach a product; the corporate files never carry it.
INVALID_COURSE = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
INVALID_COURSE_SHARE = 0.04

# The attributes and distributions of Chapter 7. Chapter 13 adds invalid values on purpose; the valid values keep
# the proportions of Chapter 7 among themselves.
COUNTRIES = ["United States", "Brazil", "India", "United Kingdom", "Germany", "France", "Spain", "Canada",
             "Australia", "Mexico", "Argentina", "Colombia", "Portugal", "Italy", "Netherlands", "Sweden",
             "Japan", "South Korea", "South Africa", "Nigeria"]
PROFESSIONS = ["Data Engineer", "Data Architect", "Data Analyst", "Data Scientist", "Developer"]
AGES = list(range(18, 51))
GENDERS = ["M", "F"]
GENDER_WEIGHTS = [49, 51]
API_GENDERS = ["M", "F", "X"]                     # 'X' is invalid: 2% of the API users
API_GENDER_WEIGHTS = [2401, 2499, 100]            # 49:51 for the other 98%
EMAIL_PROVIDERS = ["@gmail.com", "@hotmail.com", "@outlook.com", "#yahoo.com", "#google.com"]
EMAIL_PROVIDER_WEIGHTS = [288, 120, 72, 10, 10]   # 60:25:15; the '#' providers are malformed: 4%
ACCESS_POINTS = ["iphone", "android", "chrome", "safari", "firefox", "unknown"]
ACCESS_POINT_WEIGHTS = [30, 20, 20, 10, 15, 5]
VALID_PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "apple_pay", "google_pay"]
INVALID_PAYMENT_METHOD = "-----"
PAYMENT_METHODS = VALID_PAYMENT_METHODS + [INVALID_PAYMENT_METHOD]
PAYMENT_METHOD_WEIGHTS = [5335, 1455, 1164, 776, 970, 300]  # 55:15:12:8:10; '-----' is invalid: 3%
# 70% of the purchases have no discount; the others get 5%, 10%, or 15% in the proportion 50:35:15.
DISCOUNT_RATES = ["none", "0.05", "0.10", "0.15"]
DISCOUNT_WEIGHTS = [140, 30, 21, 9]
# Only credit card payments can be split into installments.
INSTALLMENTS = [1, 2, 3, 10, 12]
INSTALLMENT_WEIGHTS = [20, 15, 5, 30, 30]

# The simulated business timeline starts at midnight UTC of this day: the initial setup of the course database
# creates the catalog at that moment, the first API access happens at it, and the corporate sales are dated from it.
SIMULATION_START_DATE = "2024-06-01"

# Two consecutive API accesses are this many seconds apart.
API_EVENT_INTERVAL_SECONDS = 15
API_ROWS_PER_FILE = 100_000
API_QUERY_NAME = "generate_api_data"
API_STATE_FILE = "api_state.json"
API_FILE_PATTERN = re.compile(r"^api_access_(\d{12})_(\d{12})_part\d+\.json$")

# The Silver course catalog the API reads before each batch: maintained by the Data's Light Academy Project pipeline with AUTO CDC (SCD Type 1),
# one row per existing course, with the values of its latest change and change_timestamp, the moment they took effect.
COURSE_CATALOG_TABLE = "workspace.silver.tb_course"
COURSE_CATALOG_COLUMNS = ["course_uuid", "course_name", "course_level", "course_value", "change_timestamp"]

# The first period covered by the date dimension. generate_api_data extends it when the accesses go beyond it.
DIM_DATE_FIRST_DATE = "2024-06-01"
DIM_DATE_LAST_DATE = "2026-12-31"

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"

# COMMAND ----------

# Helpers shared by the generators: prices, files, state, and timestamps.

# The catalog over time. A course version holds the values of a course during one period of the business timeline:
# valid from valid_from_ms (inclusive) to valid_to_ms (exclusive, None while it is current). A course is created by
# the start of its first version, a price update closes the open version and opens another, and a deletion closes
# the open version. Each transaction is generated at its own business time first, and only the versions valid at
# that moment can be sold, at their own price: before its creation and from its deletion on, a course cannot be sold.
#
# Two sources build the versions:
# - the API reads the Silver catalog (_api_catalog_snapshot): one open version per existing course, valid from
#   the change_timestamp of its latest change. Every API batch starts after the latest change Silver processed, so
#   these versions are the whole catalog of the batch. Before Silver exists, the API reads the change records instead;
# - the corporate files read the change records of the course database (_cdc_course_versions), with the complete
#   price history, because their sales are dated in the past.
CourseVersion = namedtuple("CourseVersion", ["uuid", "name", "level", "price", "valid_from_ms", "valid_to_ms"])


def _course_weight(course_uuid: str) -> int:
    if course_uuid not in COURSES_BY_UUID:
        raise RuntimeError(
            f"The course {course_uuid} is not in the catalog of this setup: its tables or files were written by a "
            f"previous version of the setup. Run cleanup_chapter_13() and create_environment() before generating data.")
    return COURSES_BY_UUID[course_uuid].weight


def _catalog_at(versions: list, at_ms: int) -> list:
    """The course versions valid at at_ms, in the order of COURSES: valid_from_ms <= at_ms < valid_to_ms."""
    valid = [v for v in versions if v.valid_from_ms <= at_ms and (v.valid_to_ms is None or at_ms < v.valid_to_ms)]
    order = {course.uuid: position for position, course in enumerate(COURSES)}
    return sorted(valid, key=lambda v: order.get(v.uuid, len(order)))


def _as_of(versions: list, ts_column: str, expression_for) -> str:
    """SQL CASE that evaluates expression_for(catalog) with the course versions valid at ts_column.

    The catalog only changes where a version starts or ends, so the CASE tests those moments, latest first. Before the
    first one, the catalog is empty."""
    boundaries = sorted({v.valid_from_ms for v in versions} |
                        {v.valid_to_ms for v in versions if v.valid_to_ms is not None})
    sql = expression_for([])
    for boundary in boundaries:
        sql = (f"case when {ts_column} >= timestamp_millis({boundary}) "
               f"then {expression_for(_catalog_at(versions, boundary))} else {sql} end")
    return sql


def _sql_text(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _course_choice_sql(versions: list, ts_column: str, draw_column: str, invalid_share: float) -> str:
    """SQL expression that picks the course of each transaction from draw_column, a random number in [0, 1).
    Only the courses valid at ts_column can be picked, in the proportions of Chapter 7; a share invalid_share of the
    transactions gets the invalid course instead. When no course is valid at ts_column, the result is NULL: there is
    nothing to sell."""
    def choice(catalog):
        if not catalog:
            return "cast(null as string)"
        total = sum(_course_weight(v.uuid) for v in catalog)
        cumulative, whens = 0, []
        for version in catalog:
            cumulative += _course_weight(version.uuid)
            whens.append(f"when {draw_column} < {(1 - invalid_share) * cumulative / total:.6f} "
                         f"then {_sql_text(version.name)}")
        return f"(case {' '.join(whens)} else '{INVALID_COURSE}' end)"
    return _as_of(versions, ts_column, choice)


def _course_price_sql(versions: list, ts_column: str, name_column: str) -> str:
    """SQL expression with the price of the course version valid at ts_column (0.00 for the invalid course)."""
    def price(catalog):
        if not catalog:
            return "0"
        whens = " ".join(f"when {name_column} = {_sql_text(v.name)} then {v.price}" for v in catalog)
        return f"(case {whens} else 0 end)"
    return f"cast({_as_of(versions, ts_column, price)} as decimal(9,2))"


# The price as the sources write it, as text: '$ 99.90'.
PRICE_TEXT_SQL = "concat('$ ', cast(course_value as string))"


# The generators never ask dbutils for a path that may not exist: in a notebook, Databricks prints the failed lookup
# as "INTERNAL: No such file or directory", even when the code expects it. A path exists when its name is in the
# listing of its parent folder, and the landing volume itself is created by create_environment().

def _path_exists(path: str) -> bool:
    parent, name = path.rstrip("/").rsplit("/", 1)
    return name in _list_names(parent)


def _list_names(path: str) -> list:
    """The names of the entries of a folder, without the trailing '/' of subfolders ([] if it does not exist)."""
    path, landing = path.rstrip("/"), LANDING_PATH.rstrip("/")
    if path.startswith(landing + "/") and not _path_exists(path):
        return []
    try:
        return [f.name.rstrip("/") for f in dbutils.fs.ls(path)]
    except Exception:  # only reached for the landing volume itself, or a path outside it, that does not exist
        return []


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


def _to_ms(ts: datetime) -> int:
    return int(ts.timestamp() * 1000)


def _from_ms(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _simulation_start() -> datetime:
    return datetime.fromisoformat(SIMULATION_START_DATE).replace(tzinfo=timezone.utc)


def _midnight_on_or_after(ts: datetime) -> datetime:
    """ts itself when it is a midnight (UTC), otherwise the next midnight: the first moment of a new calendar day."""
    midnight = datetime(ts.year, ts.month, ts.day, tzinfo=timezone.utc)
    return midnight if midnight == ts else midnight + timedelta(days=1)


def _parse_business_timestamp(value) -> datetime:
    """A business timestamp given by the reader, as a datetime or as text such as '2024-06-15 09:00:00'. A value
    without a time zone is read in UTC, the time zone of the whole simulation. The precision is the millisecond."""
    ts = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    ts = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
    return _from_ms(_to_ms(ts))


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

# The catalog of the API.
#
# The API is the website of the academy, and it sells what the catalog shows. Before each batch it reads the catalog
# once, as one consistent snapshot, and it never keeps the prices between batches:
# - before the Data's Light Academy Project pipeline has created workspace.silver.tb_course, from the change records the course database wrote
#   to landing/database (the first batches of the history);
# - from then on, from workspace.silver.tb_course. A course change is visible to the API only after the Data's Light Academy Project pipeline
#   has applied it to Silver, and a change Silver has not processed yet stops the API.

CATALOG_INITIALIZATION_MESSAGE = (
    "The course database has no courses yet, so the API has nothing to sell. Run "
    "generate_database_data('initial setup') before generating API data.")


def get_silver_course_catalog():
    """The course catalog as the Silver Layer holds it now: one row per existing course, with the values of its latest
    change and change_timestamp, the moment those values took effect. A deleted course is not in the table."""
    if not spark.catalog.tableExists(COURSE_CATALOG_TABLE):
        raise RuntimeError(f"{COURSE_CATALOG_TABLE} does not exist yet: run the Data's Light Academy Project pipeline to create it.")
    catalog = spark.table(COURSE_CATALOG_TABLE)
    missing = [column for column in COURSE_CATALOG_COLUMNS if column not in catalog.columns]
    if missing:
        raise RuntimeError(
            f"{COURSE_CATALOG_TABLE} has no column {', '.join(missing)}: it was created by an older version of "
            f"the Data's Light Academy Project pipeline. Update the pipeline to the current source code and run a full refresh of tb_course.")
    return catalog.select(*COURSE_CATALOG_COLUMNS)


def _pending_course_changes(history: list, silver_rows: list) -> list:
    """The changes of the course database that Silver does not reflect yet: for each course, its latest change record
    is compared with its row in Silver. A deletion is processed when the course is no longer in Silver; an insert or an
    update, when Silver holds its values and its change_timestamp."""
    latest = {}
    for change in history:  # oldest first, so the last one of each course wins
        latest[change.course_uuid] = change
    silver = {row.course_uuid: row for row in silver_rows}
    for course_uuid in silver:
        if course_uuid not in latest:
            _course_weight(course_uuid)  # raises when the course is not in the catalog of this setup
            raise RuntimeError(
                f"{COURSE_CATALOG_TABLE} holds the course {course_uuid}, which has no change record in "
                f"{DATABASE_PATH}. Run cleanup_chapter_13() and create_environment() to start the history again.")
    pending = []
    for course_uuid, change in latest.items():
        row = silver.get(course_uuid)
        if change.change_type == "delete":
            if row is not None:
                pending.append(change)
        elif row is None or row.valid_from_ms != change.change_ms or row.course_value != change.course_value:
            pending.append(change)
    return pending


def _api_catalog_snapshot() -> dict:
    """Reads the catalog of the API once and returns what the next API batch needs:
    - source: where the catalog came from;
    - versions: the CourseVersion that can be sold;
    - latest_change_ms: the latest course change the catalog shows, deletions included;
    - pending: the change records Silver has not processed yet (always [] before Silver exists).

    Before workspace.silver.tb_course exists, the versions come from the change records of the course database. From
    then on, they are the rows of Silver: one open version per existing course, valid from its change_timestamp. A
    deletion leaves no row in Silver, so its moment comes from the change record that Silver already applied."""
    history = _cdc_history()
    if not spark.catalog.tableExists(COURSE_CATALOG_TABLE):
        if not history:
            raise RuntimeError(CATALOG_INITIALIZATION_MESSAGE)
        return {"source": f"change records in {DATABASE_PATH} ({COURSE_CATALOG_TABLE} does not exist yet)",
                "versions": _cdc_course_versions(history), "latest_change_ms": history[-1].change_ms, "pending": []}

    rows = (get_silver_course_catalog()
            .select("course_uuid", "course_name", "course_level", "course_value",
                    F.unix_millis("change_timestamp").alias("valid_from_ms"))
            .collect())
    if not rows and not history:
        raise RuntimeError(CATALOG_INITIALIZATION_MESSAGE)
    pending = _pending_course_changes(history, rows)
    pending_keys = {(change.course_uuid, change.change_ms) for change in pending}
    versions = [CourseVersion(row.course_uuid, row.course_name, row.course_level, row.course_value,
                              row.valid_from_ms, None) for row in rows]
    processed_deletions = [change.change_ms for change in history
                           if change.change_type == "delete" and (change.course_uuid, change.change_ms) not in pending_keys]
    moments = [version.valid_from_ms for version in versions] + processed_deletions
    return {"source": COURSE_CATALOG_TABLE, "versions": versions,
            "latest_change_ms": max(moments) if moments else None, "pending": pending}


def _pending_changes_message(pending: list) -> str:
    first = min(pending, key=lambda change: change.change_ms)
    return (f"The course database has {len(pending)} change(s) that {COURSE_CATALOG_TABLE} does not reflect yet, such "
            f"as the {first.change_type} of '{first.course_name}' effective at {_to_iso(_from_ms(first.change_ms))}. "
            f"Run the Data's Light Academy Project pipeline before generating API data: the next accesses happen after these changes, and the "
            f"API sells only what the Silver catalog shows.")

# COMMAND ----------

def _build_api_data(first_access_id: int, number_rows: int, first_access_date: datetime, versions: list,
                    interval_seconds: int = API_EVENT_INTERVAL_SECONDS):
    """The dbldatagen specification of the API accesses: a bounded DataFrame of exactly number_rows accesses,
    with access_id from first_access_id and access_date from first_access_date, both always increasing, one access
    every interval_seconds.

    Each access is generated in the order of the business: its access_id, then its access_date, then the course
    versions valid at that access_date (versions, see CourseVersion), then the course, its price, the discount, the
    amount paid, the installments, and the nested payload. The amount paid is the price minus the discount, and the
    installment amount is derived from it, never the other way around.

    The payload follows the journey of the visitor on the sales page:
    - anonymous (70%): the payload is empty;
    - identified (20%): only user_info;
    - product interaction (2%): user_info and product_info, without a payment;
    - purchase (8%): user_info, product_info, and payment_info.

    A share of the records carries invalid values on purpose: the IP 999.999.999.999, the access point 'unknown',
    e-mails with '#' instead of '@', the gender 'X', the course 'xxxx…' (which has no price, so its amount is 0.00),
    and the payment method '-----'. When no course is valid at the access date, there is nothing to sell, and the
    accesses that would reach a product stop at the identified stage."""
    interval_ms = interval_seconds * 1000
    first_access_ms = _to_ms(first_access_date)
    journey_stages = ["anonymous", "identified", "product_interaction", "purchase"]
    journey_stage_weights = [70, 20, 2, 8]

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
        .withColumn("access_point", StringType(), values=ACCESS_POINTS, weights=ACCESS_POINT_WEIGHTS, random=True)
        .withColumn("journey_stage", StringType(), omit=True, values=journey_stages, weights=journey_stage_weights,
                    random=True)
        .withColumn("user_code", StringType(), omit=True,
                    expr="substr(md5(concat(cast(rand() as string), cast(access_id as string))), 1, 10)",
                    baseColumn="access_id")
        .withColumn("email_provider", StringType(), omit=True, values=EMAIL_PROVIDERS,
                    weights=EMAIL_PROVIDER_WEIGHTS, random=True)
        .withColumn("gender", StringType(), omit=True, values=API_GENDERS, weights=API_GENDER_WEIGHTS, random=True)
        .withColumn("profession", StringType(), omit=True, values=PROFESSIONS, random=True)
        .withColumn("age", StringType(), omit=True, values=AGES, random=True)
        .withColumn("country", StringType(), omit=True, values=COUNTRIES, random=True)
        # The course is picked among the course versions valid at the access date, and its price comes from the same
        # version: the number for the amounts, the text for the payload.
        .withColumn("product_draw", DoubleType(), omit=True, expr="rand()", baseColumn="access_id")
        .withColumn("product_name", StringType(), omit=True,
                    expr=_course_choice_sql(versions, "access_date", "product_draw", INVALID_COURSE_SHARE),
                    baseColumn=["access_date", "product_draw"])
        .withColumn("course_value", DecimalType(9, 2), omit=True,
                    expr=_course_price_sql(versions, "access_date", "product_name"),
                    baseColumn=["access_date", "product_name"])
        .withColumn("price", StringType(), omit=True, expr=PRICE_TEXT_SQL, baseColumn="course_value")
        .withColumn("discount_rate", StringType(), omit=True, values=DISCOUNT_RATES, weights=DISCOUNT_WEIGHTS,
                    random=True)
        .withColumn("discount", DecimalType(9, 2), omit=True,
                    expr="cast(nullif(discount_rate, 'none') as decimal(9,2))", baseColumn="discount_rate")
        .withColumn("discount_amount", DecimalType(9, 2), omit=True,
                    expr="cast(course_value * coalesce(discount, 0) as decimal(9,2))",
                    baseColumn=["course_value", "discount"])
        .withColumn("amount", DecimalType(9, 2), omit=True,
                    expr="cast(course_value - discount_amount as decimal(9,2))",
                    baseColumn=["course_value", "discount_amount"])
        .withColumn("payment_method", StringType(), omit=True, values=PAYMENT_METHODS,
                    weights=PAYMENT_METHOD_WEIGHTS, random=True)
        .withColumn("base_installments", LongType(), omit=True, values=INSTALLMENTS, weights=INSTALLMENT_WEIGHTS,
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
                    expr="""case when journey_stage in ('product_interaction', 'purchase') and product_name is not null
                        then named_struct('product_name', product_name, 'price', price) end""",
                    baseColumn=["journey_stage", "product_name", "price"])
        .withColumn("payment_info", payment_info_type, omit=True,
                    expr="""case when journey_stage = 'purchase' and product_name is not null then named_struct(
                        'discount', discount, 'amount', amount, 'payment_method', payment_method,
                        'installments', installments, 'installment_amount', installment_amount) end""",
                    baseColumn=["journey_stage", "product_name", "discount", "amount", "payment_method",
                                "installments", "installment_amount"])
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


def _first_access_date(state: dict, stream_run: str, latest_change_ms: int) -> datetime:
    """Where the next batch starts on the business timeline.

    - The first batch starts at SIMULATION_START_DATE; later ones on the calendar day after the last access generated,
      and the micro-batches of one continuous stream right after the previous micro-batch.
    - The batch never starts before the latest course change of the catalog, insertions, updates, and deletions
      alike: it starts at that change when the change happened at midnight, otherwise on the next calendar day. So every
      access of the batch happens after every change the API knows, and none before a change that already exists."""
    if state is None:
        next_api_date = _simulation_start()
    else:
        previous_date = _from_iso(state["last_access_date"])
        if stream_run is not None and state.get("stream_run") == stream_run:
            next_api_date = previous_date + timedelta(seconds=API_EVENT_INTERVAL_SECONDS)
        else:
            next_api_date = _midnight_on_or_after(previous_date + timedelta(milliseconds=1))
    if latest_change_ms is None:
        return next_api_date
    return max(next_api_date, _midnight_on_or_after(_from_ms(latest_change_ms)))


API_SUMMARY_SCHEMA = ("access_id BIGINT, access_date STRING, payload STRUCT<"
                      "product_info: STRUCT<product_name: STRING, price: STRING>, "
                      "payment_info: STRUCT<discount: DECIMAL(9,2), amount: DECIMAL(9,2), payment_method: STRING, "
                      "installments: BIGINT, installment_amount: DECIMAL(9,2)>>")

# A purchase is intentionally invalid when it carries one of the problems the Silver Layer quarantines on purpose: the
# invalid course (whose amount is 0.00) or the invalid payment method. Every other purchase is a valid purchase.
INVALID_PURCHASE_SQL = (f"payload.product_info.product_name = '{INVALID_COURSE}' "
                        f"OR payload.payment_info.amount = 0 "
                        f"OR payload.payment_info.payment_method = '{INVALID_PAYMENT_METHOD}'")


def _api_batch_summary(prefix: str) -> dict:
    """Reads back the files of a published batch and counts what they actually hold. The generator draws unseeded
    random values, so the published files, not the generator, are the source of the statistics."""
    accesses = spark.read.schema(API_SUMMARY_SCHEMA).json(f"{STREAM_PATH}/{prefix}_part*.json")
    purchases = accesses.where("payload.payment_info IS NOT NULL")
    invalid = purchases.where(INVALID_PURCHASE_SQL)
    valid = purchases.where(f"NOT ({INVALID_PURCHASE_SQL})")
    by_course = (valid
                 .groupBy(F.col("payload.product_info.product_name").alias("course_name"),
                          F.col("payload.product_info.price").alias("base_price"))
                 .agg(F.count("*").alias("purchases"), F.sum("payload.payment_info.amount").alias("amount_paid"))
                 .orderBy("course_name", "base_price")
                 .collect())
    counts = accesses.agg(F.count("*").alias("accesses"),
                          F.min("access_date").alias("first_access_date"),
                          F.max("access_date").alias("last_access_date")).first()
    return {"accesses": counts.accesses, "first_access_date": counts.first_access_date,
            "last_access_date": counts.last_access_date, "purchases": purchases.count(),
            "valid_purchases": valid.count(), "invalid_purchases": invalid.count(),
            "valid_purchases_by_course": [row.asDict() for row in by_course]}


def _print_api_batch_summary(batch: dict):
    summary = batch["summary"]
    latest_change = batch["latest_course_change"] or "none"
    print(f"API batch summary\n"
          f"  access events ................. {summary['accesses']} "
          f"(access_id {batch['first_access_id']} to {batch['last_access_id']})\n"
          f"  access dates .................. {summary['first_access_date']} to {summary['last_access_date']}\n"
          f"  completed purchases ........... {summary['purchases']}\n"
          f"    valid purchases ............. {summary['valid_purchases']}\n"
          f"    intentionally invalid ....... {summary['invalid_purchases']}\n"
          f"  course catalog read from ...... {batch['catalog_source']}\n"
          f"  latest course change in it .... {latest_change}\n"
          f"  files published ............... {batch['files']}\n"
          f"  courses available ({len(batch['courses_available'])}):")
    for course in batch["courses_available"]:
        print(f"    {course['course_name']:<46} $ {course['course_value']:>7}  "
              f"(since {course['valid_from']})")
    print("  valid purchases by course and base price:")
    for row in summary["valid_purchases_by_course"]:
        print(f"    {row['course_name']:<46} {row['base_price']:>9}  {row['purchases']:>7} purchase(s)  "
              f"$ {row['amount_paid']}")


def _write_api_batch(number_rows: int, stream_run: str = None) -> dict:
    """Generates, publishes, and records one batch of exactly number_rows API accesses.

    The batch reads the catalog of the API first (_api_catalog_snapshot). It starts at the access_id after the last one
    generated and at the moment given by _first_access_date. A course change that Silver has not processed yet stops
    a batch call with an error; a micro-batch of the continuous stream is skipped instead (None), and the stream
    resumes once the Data's Light Academy Project pipeline has processed the change."""
    state = _load_api_state()
    catalog = _api_catalog_snapshot()
    if catalog["pending"]:
        if stream_run is not None:
            return None
        raise RuntimeError(_pending_changes_message(catalog["pending"]))

    first_access_id = 1 if state is None else state["last_access_id"] + 1
    first_access_date = _first_access_date(state, stream_run, catalog["latest_change_ms"])
    last_access_id = first_access_id + number_rows - 1
    last_access_date = first_access_date + timedelta(seconds=API_EVENT_INTERVAL_SECONDS * (number_rows - 1))
    prefix = _batch_prefix(first_access_id, last_access_id)
    staging_dir = f"{STAGING_PATH}/{prefix}"

    # 1. Spark writes the batch to the staging folder.
    (_build_api_data(first_access_id, number_rows, first_access_date, catalog["versions"])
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

    batch = {"first_access_id": first_access_id, "last_access_id": last_access_id,
             "first_access_date": _to_iso(first_access_date), "last_access_date": _to_iso(last_access_date),
             "files": files, "catalog_source": catalog["source"],
             "latest_course_change": (_to_iso(_from_ms(catalog["latest_change_ms"]))
                                      if catalog["latest_change_ms"] is not None else None),
             "courses_available": [{"course_uuid": v.uuid, "course_name": v.name, "course_value": str(v.price),
                                    "valid_from": _to_iso(_from_ms(v.valid_from_ms))}
                                   for v in _catalog_at(catalog["versions"], _to_ms(first_access_date))]}
    if stream_run is None:
        batch["summary"] = _api_batch_summary(prefix)
    return batch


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

    Before each batch, the course catalog and its prices are read once: from the change records of the course
    database until the Data's Light Academy Project pipeline creates the Silver course table (COURSE_CATALOG_TABLE), and from that table
    afterwards. The batch starts after the latest course change of the catalog. Once Silver exists, a course change
    that the Data's Light Academy Project pipeline has not processed yet stops the call: run the pipeline first.

    run_as_batch=True: writes exactly number_rows new accesses, prints a summary of what was written, and stops. This
    is the mode for the Free Edition.
    run_as_batch=False: starts a continuous stream that writes about number_rows accesses per second until
    stop_api_stream() is called. It needs compute that keeps a streaming query running (not the Free Edition). While
    a course change waits for the Data's Light Academy Project pipeline, its micro-batches write nothing.
    Both modes share the same state, so their access IDs and dates never overlap."""
    if not isinstance(number_rows, int) or number_rows < 1:
        raise ValueError(f"number_rows must be a positive integer, got {number_rows!r}")
    if _active_api_stream() is not None:
        raise RuntimeError(f"The streaming query '{API_QUERY_NAME}' is active. Call stop_api_stream() first.")

    if run_as_batch:
        batch = _write_api_batch(number_rows)
        print(f"{number_rows} accesses written to '{STREAM_PATH}': access_id {batch['first_access_id']} to "
              f"{batch['last_access_id']}, from {batch['first_access_date']} to {batch['last_access_date']}.")
        _print_api_batch_summary(batch)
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
    '$ 99.90' and '15%', as the companies write them.

    The companies send their files after the sales, so each file reports sales of the period the business has already
    lived: from SIMULATION_START_DATE to the current business date (see _business_date). The files only carry the
    day of a sale, which is read as midnight UTC of that day, and the course and its price come from the course
    version valid at that moment, in the change records of the course database. A file generated after a price change
    can still report older sales, at their original price: a late-arriving fact."""
    if not isinstance(number_rows, int) or number_rows < 1:
        raise ValueError(f"number_rows must be a positive integer, got {number_rows!r}")

    history = _cdc_history()
    if not history:
        raise RuntimeError("The course database has no courses yet: run generate_database_data('initial setup') "
                           "before generating corporate purchases.")
    versions = _cdc_course_versions(history)
    first_sale_date = _simulation_start().date()
    last_sale_date = _business_date(history)
    sale_ts = "cast(sale_date as timestamp)"  # midnight UTC of the sale date
    companies = ["Company A", "Company B", "Company C", "Company D", "Company E", "Company F", "Company G",
                 "Company H", "Company I", "Company J", "Company L", "Company M", "Company N"]
    company_weights = [30, 5, 3, 2, 10, 1, 5, 15, 1, 8, 5, 12, 7]
    sale_days = (last_sale_date - first_sale_date).days + 1

    spec = (
        dg.DataGenerator(spark, name="file_data", rows=number_rows, partitions=8,
                         randomSeedMethod="fixed", randomSeed=-1)
        .withColumn("sale_date", "date",
                    expr=f"date_add(date'{first_sale_date}', cast(floor(rand() * {sale_days}) as int))")
        .withColumn("company_name", StringType(), values=companies, weights=company_weights, random=True)
        .withColumn("gender", StringType(), values=GENDERS, weights=GENDER_WEIGHTS, random=True)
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
        .withColumn("course_draw", DoubleType(), omit=True, expr="rand()")
        .withColumn("course", StringType(), expr=_course_choice_sql(versions, sale_ts, "course_draw", 0),
                    baseColumn=["sale_date", "course_draw"])
        .withColumn("course_value", DecimalType(9, 2), omit=True, expr=_course_price_sql(versions, sale_ts, "course"),
                    baseColumn=["sale_date", "course"])
        .withColumn("price", StringType(), expr=PRICE_TEXT_SQL, baseColumn="course_value")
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
    print(f"A CSV file with {number_rows} rows was written to '{FILES_PATH}' ({name}_part00000.csv), with sales "
          f"from {first_sale_date} to {last_sale_date}.")

# COMMAND ----------

CDC_SCHEMA = StructType([
    StructField("course_uuid", StringType()),
    StructField("course_name", StringType()),
    StructField("course_level", StringType()),
    StructField("course_value", DecimalType(9, 2)),
    StructField("change_type", StringType()),
    StructField("change_timestamp", TimestampType()),
])


def _cdc_history():
    """All the change records already written to landing/database, oldest first ([] before the initial setup), with
    change_ms, the change_timestamp in milliseconds since the epoch. The history itself is the state of the course
    database, so no separate state file is needed."""
    if not any(name.endswith(".csv") for name in _list_names(DATABASE_PATH)):
        return []
    history = (spark.read.schema(CDC_SCHEMA).option("header", True).option("timestampFormat", TIMESTAMP_FORMAT)
               .csv(DATABASE_PATH)
               .withColumn("change_ms", F.unix_millis("change_timestamp"))
               .orderBy("change_timestamp").collect())
    if any(change.course_uuid not in COURSES_BY_UUID for change in history):
        raise RuntimeError(
            f"{DATABASE_PATH} holds changes of courses that are not in the catalog, written by a previous version of "
            f"this setup. Run cleanup_chapter_13() and create_environment() before generating data.")
    return history


def _cdc_course_versions(history: list) -> list:
    """The complete price history of the courses, as CourseVersion, from the change records of the course database:
    an insert opens a version, an update closes the open version and opens another, and a delete closes the open
    version. The corporate files use it, because their sales are dated in the past."""
    versions, open_versions = [], {}
    for change in history:
        current = open_versions.pop(change.course_uuid, None)
        if current is not None:
            versions.append(current._replace(valid_to_ms=change.change_ms))
        if change.change_type != "delete":
            open_versions[change.course_uuid] = CourseVersion(change.course_uuid, change.course_name,
                                                              change.course_level, change.course_value,
                                                              change.change_ms, None)
    return versions + list(open_versions.values())


def _business_date(history: list) -> date:
    """The current day of the simulated business: the day of the last API access or of the latest course change,
    whichever comes last (SIMULATION_START_DATE before both). The corporate files report sales up to this day."""
    moments = [_simulation_start()]
    api_state = _load_api_state()
    if api_state is not None:
        moments.append(_from_iso(api_state["last_access_date"]))
    if history:
        moments.append(_from_ms(history[-1].change_ms))
    return max(moments).date()


def _latest_event(history: list) -> datetime:
    """The latest moment of the simulated history: the last access of the API, the end of the day of the last
    corporate sale, or the last change of the course database, whichever comes last. A corporate sale is known only by
    its day, so the whole day counts as part of the history."""
    events = [_simulation_start()]
    api_state = _load_api_state()
    if api_state is not None:
        events.append(_from_iso(api_state["last_access_date"]))
    if any(name.endswith(".csv") for name in _list_names(FILES_PATH)):
        last_sale = (spark.read.option("header", True).csv(FILES_PATH)
                     .agg(F.max(F.to_date("sale_date"))).first()[0])
        events.append(datetime(last_sale.year, last_sale.month, last_sale.day, tzinfo=timezone.utc) + timedelta(days=1))
    if history:
        events.append(_from_ms(history[-1].change_ms))
    return max(events)


def generate_database_data(type_of_data: str = "initial setup", effective_timestamp=None):
    """Simulates the CDC process of the course database: writes a new CSV file of change records to landing/database.

    'initial setup' creates the five courses of the catalog at the start of the business timeline
                    (SIMULATION_START_DATE, midnight UTC). It runs once: when the history already exists, nothing is
                    written.
    'update row'    changes the price of 'Building a Data Lakehouse with SQL and SDP' from 99.90 to 79.90.
    'delete row'    deletes 'Book Club - Delta Lake the Definitive Guide'.

    An update or a delete takes effect one second after the latest event of the simulated history, so the
    transactions already generated keep their values and the next ones follow the change. effective_timestamp sets
    another moment instead, such as '2024-07-01 00:00:00' (UTC): it must come after the latest event of the history,
    because the business only moves forward. Run the Data's Light Academy Project pipeline after each change: the API sells only what the
    Silver catalog shows. The course_uuid of a course never changes. To start the history from scratch, run
    cleanup_chapter_13() and create_environment()."""
    if type_of_data not in ("initial setup", "update row", "delete row"):
        raise ValueError(f"type_of_data must be 'initial setup', 'update row' or 'delete row', got {type_of_data!r}")
    if type_of_data == "initial setup" and effective_timestamp is not None:
        raise ValueError("The initial setup always takes effect at SIMULATION_START_DATE: effective_timestamp applies "
                         "only to 'update row' and 'delete row'.")

    _discard_staging("course_changes_")
    history = _cdc_history()

    if type_of_data == "initial setup":
        if history:
            print(f"The course database was already initialized ({len(history)} change records): nothing was written.")
            return
        change_type, change_timestamp = "insert", _simulation_start()
        rows = [(course.uuid, course.name, course.level, course.price, change_type, change_timestamp)
                for course in COURSES]
    else:
        if not history:
            raise RuntimeError("Run generate_database_data('initial setup') before updating or deleting a course.")
        course_uuid = PRICE_UPDATE[0] if type_of_data == "update row" else DELETED_COURSE_UUID
        current = [change for change in history if change.course_uuid == course_uuid][-1]
        if current.change_type == "delete":
            print(f"The course '{current.course_name}' was already deleted: nothing was written.")
            return
        change_type = "update" if type_of_data == "update row" else "delete"
        value = PRICE_UPDATE[1] if change_type == "update" else current.course_value
        if change_type == "update" and current.course_value == value:
            print(f"The price of '{current.course_name}' is already {value}: nothing was written.")
            return
        latest_event = _latest_event(history)
        if effective_timestamp is None:
            change_timestamp = latest_event + timedelta(seconds=1)
        else:
            change_timestamp = _parse_business_timestamp(effective_timestamp)
            if change_timestamp <= latest_event:
                raise ValueError(
                    f"effective_timestamp {_to_iso(change_timestamp)} is not after the latest event of the simulated "
                    f"history ({_to_iso(latest_event)}). A change can only take effect after every transaction and "
                    f"change already generated, so it never rewrites them. Choose a later moment, or omit "
                    f"effective_timestamp to use the next second of the history.")
        rows = [(course_uuid, current.course_name, current.course_level, value, change_type, change_timestamp)]

    name = f"course_changes_{change_timestamp:%Y%m%d%H%M%S}_{change_type}"
    staging_dir = f"{STAGING_PATH}/{name}"
    (spark.createDataFrame(rows, CDC_SCHEMA)
        .coalesce(1)
        .write.format("csv").mode("overwrite").option("header", True).option("sep", ",")
        .option("timestampFormat", TIMESTAMP_FORMAT)
        .save(staging_dir))
    _publish(staging_dir, DATABASE_PATH, name, "csv")
    dbutils.fs.rm(staging_dir, recurse=True)
    print(f"The {type_of_data} change records ({len(rows)}) were written to '{DATABASE_PATH}' "
          f"({name}_part00000.csv), effective from {_to_iso(change_timestamp)}. Run the Data's Light Academy Project pipeline to apply them "
          f"to the Silver catalog before generating API data.")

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
    generator state, so the next API batch starts again from access_id 1 and from SIMULATION_START_DATE.
    Delete the Data's Light Academy Project pipeline from the Jobs & Pipelines page first: deleting the pipeline does not drop the tables it maintains, and DROP SCHEMA ... CASCADE removes them."""
    stop_api_stream()
    for schema in ["gold", "silver", "bronze"]:
        spark.sql(f"DROP SCHEMA IF EXISTS workspace.{schema} CASCADE")
        print(f"schema workspace.{schema} dropped")

# COMMAND ----------

cleanup_chapter_13()
