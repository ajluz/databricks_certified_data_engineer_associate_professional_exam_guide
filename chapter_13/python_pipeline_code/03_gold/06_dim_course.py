from pyspark import pipelines as dp
from pyspark.sql.functions import expr


dp.create_streaming_table(
    name="workspace.gold.dim_course",
    comment="Course dimension with history (SCD Type 2): one row per version of each course, with a surrogate key per version, validity in __START_AT and __END_AT, and the members Unknown (-1) and Not applicable (-2).",
    table_properties={"quality": "gold"},
)

# Default members, only once (once=True): the flow reads the view once and stays idle, so the
# members are never sent again, not even when catalog changes arrive. Same arguments as the flow
# of the versions.
dp.create_auto_cdc_flow(
    name="gold_dim_course_members_flow",
    target="workspace.gold.dim_course",
    source="vw_gold_dim_course_members",
    keys=["course_uuid"],
    apply_as_deletes=expr("change_type = 'delete'"),
    sequence_by="change_timestamp",
    except_column_list=["change_type", "change_timestamp"],
    stored_as_scd_type=2,
    once=True,
)

# Versions of the courses, from the change feed.
dp.create_auto_cdc_flow(
    name="gold_dim_course_flow",
    target="workspace.gold.dim_course",
    source="vw_gold_dim_course_course_data",
    keys=["course_uuid"],
    apply_as_deletes=expr("change_type = 'delete'"),
    sequence_by="change_timestamp",
    except_column_list=["change_type", "change_timestamp"],
    stored_as_scd_type=2,
)
