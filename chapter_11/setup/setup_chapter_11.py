# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F
from datetime import datetime, timezone
import builtins
import zlib

CHAPTER_NUMBER = "11"


def volume_path(chapter_number: str = CHAPTER_NUMBER) -> str:
    return f"/Volumes/workspace/default/chapter_{chapter_number}"


def drop_volume(chapter_number: str = CHAPTER_NUMBER):
    spark.sql(f"DROP VOLUME IF EXISTS workspace.default.chapter_{chapter_number}")


def create_volume(chapter_number: str = CHAPTER_NUMBER):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS workspace.default.chapter_{chapter_number}")

# COMMAND ----------

def _ip_access_delivery(delivery: int, rows_per_delivery: int, distinct_ips: int, invalid_ip_rate: float, seed: int, base_epoch: int):
    """One delivery of accesses: access_date, ip_address, access_point. A share of rows carries the invalid address 999.999.999.999."""
    access_points = ['iphone', 'android', 'chrome', 'safari', 'firefox', 'unknown']
    access_point_array = F.array(*[F.lit(a) for a in access_points])

    def _octet(n: int):
        return F.pmod(F.xxhash64(F.col("ip_id"), F.lit(seed + n)), F.lit(254)) + 1

    invalid_bucket = int(invalid_ip_rate * 1000)

    return (
        spark.range(rows_per_delivery)
            .withColumn("ip_id", F.pmod(F.xxhash64("id", F.lit(delivery), F.lit(seed)), F.lit(distinct_ips)))
            .withColumn(
                "ip_address",
                F.when(
                    F.pmod(F.xxhash64("id", F.lit(delivery), F.lit(seed + 30)), F.lit(1000)) < F.lit(invalid_bucket),
                    F.lit("999.999.999.999")
                ).otherwise(F.format_string("%d.%d.%d.%d", _octet(1), _octet(2), _octet(3), _octet(4)))
            )
            .withColumn(
                "access_date",
                F.timestamp_seconds(
                    F.lit(base_epoch + delivery * 3600)
                    + F.pmod(F.xxhash64("id", F.lit(delivery), F.lit(seed + 10)), F.lit(3600))
                )
            )
            .withColumn(
                "access_point",
                F.element_at(
                    access_point_array,
                    (F.pmod(F.xxhash64("id", F.lit(delivery), F.lit(seed + 20)), F.lit(len(access_points))) + 1).cast("int")
                )
            )
            .select("access_date", "ip_address", "access_point")
    )


def _folder_seed(folder: str, seed: int) -> int:
    """ip_access_data keeps the seed it is given; any other folder gets a seed of its own, so its accesses are not a copy of ip_access_data."""
    return seed if folder == "ip_access_data" else seed + zlib.crc32(folder.encode()) % 10_000


def _write_ip_access_deliveries(output_path: str, first_delivery: int, deliveries: int, rows_per_delivery: int, distinct_ips: int, resend_rate: float, invalid_ip_rate: float, seed: int):
    base_epoch = int(datetime(2026, 7, 1, tzinfo=timezone.utc).timestamp())
    for delivery in range(first_delivery, first_delivery + deliveries):
        df_delivery = _ip_access_delivery(delivery, rows_per_delivery, distinct_ips, invalid_ip_rate, seed, base_epoch)
        df_resent = df_delivery.sample(fraction=resend_rate, seed=seed + delivery)
        (df_delivery.unionByName(df_resent)
            .repartition(1)
            .sortWithinPartitions("access_date")
            .write
            .mode("append")
            .json(output_path))


def generate_ip_access_files(
    chapter_number: str = CHAPTER_NUMBER,
    folder: str = "ip_access_data",
    deliveries: int = 10,
    rows_per_delivery: int = 1000,
    distinct_ips: int = 2000,
    resend_rate: float = 0.1,
    invalid_ip_rate: float = 0.05,
    seed: int = 42,
    ):
    """Resets the folder and writes `deliveries` JSON files of accesses (one file per delivery, one hour apart)."""
    output_path = f"{volume_path(chapter_number)}/{folder}"
    dbutils.fs.rm(output_path, True)
    _write_ip_access_deliveries(output_path, 0, deliveries, rows_per_delivery, distinct_ips, resend_rate, invalid_ip_rate, _folder_seed(folder, seed))
    print(f"{deliveries} delivery file(s) written to {output_path}")


def deliver_ip_access_files(
    chapter_number: str = CHAPTER_NUMBER,
    folder: str = "ip_access_data",
    deliveries: int = 1,
    rows_per_delivery: int = 1000,
    distinct_ips: int = 2000,
    resend_rate: float = 0.1,
    invalid_ip_rate: float = 0.05,
    seed: int = 42,
    ):
    """Appends `deliveries` new JSON files to the folder, continuing from the number of files already there (later timestamps)."""
    output_path = f"{volume_path(chapter_number)}/{folder}"
    try:
        existing = [f for f in dbutils.fs.ls(output_path) if f.name.endswith(".json")]
    except Exception:
        existing = []
    first_delivery = len(existing)
    _write_ip_access_deliveries(output_path, first_delivery, deliveries, rows_per_delivery, distinct_ips, resend_rate, invalid_ip_rate, _folder_seed(folder, seed))
    print(f"{deliveries} new delivery file(s) written to {output_path} (deliveries {first_delivery} to {first_delivery + deliveries - 1})")

# COMMAND ----------

CUSTOMER_CHANGE_DELIVERIES = {
    0: [
        (1, "Ana",   "Lisbon", "INSERT", "2026-07-01 09:00:00"),
        (2, "Bruno", "Porto",  "INSERT", "2026-07-01 09:05:00"),
        (3, "Carla", "Braga",  "INSERT", "2026-07-01 09:10:00"),
    ],
    1: [
        (2, "Bruno", "Faro",   "UPDATE", "2026-07-01 10:00:00"),
        (3, "Carla", "Braga",  "DELETE", "2026-07-01 10:30:00"),
        (4, "Diego", "Porto",  "INSERT", "2026-07-01 10:45:00"),
        # late change: older than the UPDATE above, must be discarded by SEQUENCE BY
        (2, "Bruno", "Coimbra", "UPDATE", "2026-07-01 09:30:00"),
    ],
    2: [
        (1, "Ana",   "Porto",  "UPDATE", "2026-07-01 11:00:00"),
        (2, "Bruno", "Aveiro", "UPDATE", "2026-07-01 11:15:00"),
    ],
}


def generate_customer_changes(chapter_number: str = CHAPTER_NUMBER, delivery: int = 0):
    """Writes one JSON file with the change records of the given delivery into customer_changes/ (delivery 0 resets the folder)."""
    if delivery not in CUSTOMER_CHANGE_DELIVERIES:
        raise ValueError(f"delivery must be one of {sorted(CUSTOMER_CHANGE_DELIVERIES)}, got {delivery!r}")
    output_path = f"{volume_path(chapter_number)}/customer_changes"
    if delivery == 0:
        dbutils.fs.rm(output_path, True)
    df = spark.createDataFrame(
        CUSTOMER_CHANGE_DELIVERIES[delivery],
        "customer_id INT, customer_name STRING, customer_city STRING, cdc_change_type STRING, cdc_change_timestamp STRING"
    )
    df.repartition(1).write.mode("append").json(output_path)
    print(f"delivery {delivery}: {df.count()} change record(s) written to {output_path}")

# COMMAND ----------

# Every table of Chapter 11 published to Unity Catalog: the tables, streaming tables and materialized views
# of the pipelines, of Lakeflow Designer and of the exploration notebook. Temporary views (vw_*) exist only
# inside the pipeline definition; their names are listed in case one was created as a view outside the pipeline.
CHAPTER_11_OBJECTS = [
    "tb_products",
    "tb_ip_access", "tb_ip_access_all", "tb_ip_access_validation",
    "tb_ip_access_clean", "tb_ip_access_fail", "tb_ip_access_quarantine",
    "mv_access_by_point", "mv_ip_access_valid", "mv_ip_access_invalid",
    "tb_silver_products", "tb_gold_products", "mv_products_by_level",
    "tb_gold_products_snapshot_scd1", "tb_gold_products_snapshot_scd2",
    "tb_designer_silver_products", "tb_designer_gold_products",
    "vw_ip_access_typed", "vw_ip_access_valid", "vw_ip_access_invalid", "vw_gold_products_members",
]

# Materialized views and views first, since they read from the tables; streaming tables and tables use DROP TABLE.
_DROP_ORDER = {"MATERIALIZED_VIEW": 0, "VIEW": 1, "STREAMING_TABLE": 2}
_DROP_STATEMENT = {"MATERIALIZED_VIEW": "DROP MATERIALIZED VIEW", "VIEW": "DROP VIEW"}


def drop_chapter_objects(names: list, catalog: str = "workspace", schema: str = "default"):
    """Drops each object of `names` that exists in catalog.schema, with the statement of its type."""
    names_in = ", ".join(f"'{n}'" for n in names)
    objects = spark.sql(f"""
        SELECT table_name, table_type
        FROM {catalog}.information_schema.tables
        WHERE table_schema = '{schema}' AND table_name IN ({names_in})
    """).collect()
    for obj in sorted(objects, key=lambda o: _DROP_ORDER.get(o.table_type, 3)):
        statement = _DROP_STATEMENT.get(obj.table_type, "DROP TABLE")
        spark.sql(f"{statement} IF EXISTS {catalog}.{schema}.{obj.table_name}")
        print(f"{obj.table_type.lower()} {catalog}.{schema}.{obj.table_name} dropped")
    if not objects:
        print(f"no object of the chapter found in {catalog}.{schema}")


# The flows of Chapter 11 are published to Unity Catalog as well, and they stay there after the pipeline is deleted.
# The named flows (CREATE FLOW / @dp.append_flow), plus the default flow of each streaming table, named after the table.
CHAPTER_11_FLOWS = [
    "ip_access_app_flow", "ip_access_web_flow",
    "tb_silver_products_flow", "tb_gold_products_flow", "tb_gold_products_members_flow",
    "tb_ip_access", "tb_ip_access_validation", "tb_ip_access_clean",
    "tb_ip_access_fail", "tb_ip_access_quarantine",
    "tb_gold_products_snapshot_scd1", "tb_gold_products_snapshot_scd2",
]


def drop_chapter_flows(names: list, catalog: str = "workspace", schema: str = "default"):
    """Drops each flow of `names` in catalog.schema. There is no SQL command that lists flows, so every name is tried with IF EXISTS."""
    for name in names:
        spark.sql(f"DROP FLOW IF EXISTS {catalog}.{schema}.{name}")
    print(f"flows of the chapter dropped from {catalog}.{schema}")


def cleanup_chapter_11(chapter_number: str = CHAPTER_NUMBER):
    """Drops the flows, tables, streaming tables, materialized views and views of Chapter 11, and the chapter volume.
    Delete the jobs of Chapter 12 and chapter_11_pipeline from the Jobs & Pipelines page first: deleting a pipeline does not drop the tables and flows it maintains."""
    drop_chapter_flows(CHAPTER_11_FLOWS)
    drop_chapter_objects(CHAPTER_11_OBJECTS)
    drop_volume(chapter_number)
    print(f"volume workspace.default.chapter_{chapter_number} dropped")

# COMMAND ----------

create_volume(CHAPTER_NUMBER)

# COMMAND ----------

# DBTITLE 1,Cell 1
# MAGIC %sql 
# MAGIC CREATE TABLE IF NOT EXISTS workspace.default.tb_products
# MAGIC AS
# MAGIC WITH tb_products_values AS (
# MAGIC     SELECT * FROM VALUES
# MAGIC         -- product_uuid, product_name, level, base_price, SysStartTime, SysEndTime,
# MAGIC         -- __START_AT (internal value, cdc timestamp, SysStartTime),
# MAGIC         -- __END_AT   (internal value, cdc timestamp, SysStartTime)
# MAGIC         ('103ca5e0132cde4675f7a3df412f7f6a', 'Data Heroes Mentorship Program', 'advanced', 997.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('106070d4fc72670bf38e3df6db376b3a', 'Mastering SQL on Databricks', 'intermediate', 247.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('ebb32f8503e8c1c9307a85538c7a193e', 'Book Club - Spark the Definitive Guide', 'advanced', 297.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('029100343db8f4447c8a9fdfc68b8298', 'Building a Data Lakehouse with SQL and SDP', 'beginner', 79.90,
# MAGIC             '2026-11-27 20:11:32.511863', '9999-12-31 23:59:59.999999',
# MAGIC             '00000000000000000008', '2026-11-27 20:11:32.510', '2026-11-27 20:11:32.511863',
# MAGIC             NULL, NULL, NULL),
# MAGIC         ('029100343db8f4447c8a9fdfc68b8298', 'Building a Data Lakehouse with SQL and SDP', 'beginner', 99.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             '00000000000000000008', '2026-11-27 20:11:32.510', '2026-11-27 20:11:32.511863'),
# MAGIC         ('65fb2636ac2327050fba548d543e03b0', 'Book Club - Delta Lake the Definitive Guide', 'advanced', 297.90,
# MAGIC             '2026-11-27 19:48:02.677981', '9999-12-31 23:59:59.999999',
# MAGIC             '', NULL, '2026-11-27 19:48:02.677981',
# MAGIC             '00000000000000000009', '2026-11-27 20:11:32.517', NULL)
# MAGIC     AS t(
# MAGIC         product_uuid, product_name, level, base_price, sys_start_time, sys_end_time,
# MAGIC         start_internal_value, start_cdc_timestamp, start_sys_start_time,
# MAGIC         end_internal_value, end_cdc_timestamp, end_sys_start_time
# MAGIC     )
# MAGIC ), tb_products AS (
# MAGIC     SELECT
# MAGIC         product_uuid,
# MAGIC         product_name,
# MAGIC         level,
# MAGIC         CAST(base_price AS DECIMAL(10, 2)) AS base_price,
# MAGIC         CAST(sys_start_time AS TIMESTAMP) AS SysStartTime,
# MAGIC         CAST(sys_end_time AS TIMESTAMP) AS SysEndTime,
# MAGIC         named_struct(
# MAGIC             '__cdc_internal_value', start_internal_value,
# MAGIC             '__cdc_timestamp_value', CAST(start_cdc_timestamp AS TIMESTAMP),
# MAGIC             'SysStartTime', CAST(start_sys_start_time AS TIMESTAMP)
# MAGIC         ) AS __START_AT,
# MAGIC         CASE
# MAGIC             WHEN end_internal_value IS NULL THEN NULL
# MAGIC             ELSE named_struct(
# MAGIC                 '__cdc_internal_value', end_internal_value,
# MAGIC                 '__cdc_timestamp_value', CAST(end_cdc_timestamp AS TIMESTAMP),
# MAGIC                 'SysStartTime', CAST(end_sys_start_time AS TIMESTAMP)
# MAGIC             )
# MAGIC         END AS __END_AT
# MAGIC     FROM tb_products_values
# MAGIC )
# MAGIC SELECT * FROM tb_products;