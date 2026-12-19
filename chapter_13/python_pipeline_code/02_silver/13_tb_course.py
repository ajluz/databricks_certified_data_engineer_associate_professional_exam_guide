from pyspark import pipelines as dp
from pyspark.sql.functions import expr


dp.create_streaming_table(
    name="workspace.silver.tb_course",
    comment="Course catalog: one record per course, with the values of the latest change and change_timestamp, the moment they took effect; deleted courses do not appear.",
    table_properties={"quality": "silver"},
    expect_all={
        "check_course_uuid": "course_uuid IS NOT NULL",
        "check_course_name": "course_name IS NOT NULL",
        "check_course_value": "course_value IS NOT NULL AND course_value > 0",
    },
)

# SCD Type 1: keeps only the latest version of each course; a delete removes the course.
dp.create_auto_cdc_flow(
    name="silver_tb_course_flow",
    target="workspace.silver.tb_course",
    source="vw_bronze_tb_course",
    keys=["course_uuid"],
    apply_as_deletes=expr("change_type = 'delete'"),
    sequence_by="change_timestamp",
    except_column_list=["change_type", "processing_time"],
    stored_as_scd_type=1,
)
