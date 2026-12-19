from datetime import datetime

from pyspark import pipelines as dp


dp.create_streaming_table(
    name="workspace.gold.dim_user",
    comment="User dimension: one record per user of silver.tb_user (SCD Type 1), with a stable surrogate key and the members Unknown (-1) and Not applicable (-2).",
    table_properties={"quality": "gold"},
)


# Default members, loaded only once: the snapshot is returned only when no version was processed.
# A snapshot treats the missing keys as deleted in its version: the 1900 version is older than any
# silver row, so the users are not deleted. Do not change the version.
def dim_user_members(latest_snapshot_version):
    if latest_snapshot_version is not None:
        return None
    members = spark.sql("""
        SELECT CAST(-1 AS BIGINT) AS sk_user, '-1' AS user_uuid,
               'Unknown' AS user_name, 'Unknown' AS user_email,
               CAST(NULL AS INT) AS user_age, 'Unknown' AS user_gender,
               'Unknown' AS user_country, 'Unknown' AS user_profession,
               'Unknown' AS user_company, 'Unknown' AS source,
               current_timestamp() AS load_date
        UNION ALL
        SELECT CAST(-2 AS BIGINT), '-2', 'Not applicable', 'Not applicable', CAST(NULL AS INT),
               'Not applicable', 'Not applicable', 'Not applicable', 'Not applicable',
               'Not applicable', current_timestamp()
    """)
    return members, datetime(1900, 1, 1)


dp.create_auto_cdc_from_snapshot_flow(
    target="workspace.gold.dim_user",
    source=dim_user_members,
    keys=["user_uuid"],
    stored_as_scd_type=1,
)

# Users. Silver does not deliver deletions, so there is no delete condition.
dp.create_auto_cdc_flow(
    name="gold_dim_user_tb_user_flow",
    target="workspace.gold.dim_user",
    source="vw_gold_dim_user_tb_user",
    keys=["user_uuid"],
    sequence_by="silver_load_date",
    except_column_list=["silver_load_date"],
    stored_as_scd_type=1,
)
