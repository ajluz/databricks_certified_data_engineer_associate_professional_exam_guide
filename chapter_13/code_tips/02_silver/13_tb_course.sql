CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_course (
  CONSTRAINT check_course_uuid  EXPECT (course_uuid IS NOT NULL),
  CONSTRAINT check_course_name  EXPECT (course_name IS NOT NULL),
  CONSTRAINT check_course_value EXPECT (course_value IS NOT NULL AND course_value > 0)
)
COMMENT 'Course catalog: one record per course, with the values of the latest change and change_timestamp, the moment they took effect; deleted courses do not appear.'
TBLPROPERTIES ("quality" = "silver");

-- SCD Type 1: keeps only the latest version of each course; a delete removes the course.
CREATE FLOW silver_tb_course_flow AS AUTO CDC INTO workspace.silver.tb_course
FROM STREAM(vw_bronze_tb_course)
KEYS (course_uuid)
APPLY AS DELETE WHEN change_type = 'delete'
SEQUENCE BY change_timestamp
COLUMNS * EXCEPT (change_type, processing_time)
STORED AS SCD TYPE 1;
