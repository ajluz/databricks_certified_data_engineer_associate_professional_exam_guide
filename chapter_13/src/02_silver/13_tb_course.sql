-- Silver layer: course catalog, the latest version of each course (SCD Type 1).
-- Reads the catalog changes in vw_bronze_tb_course through an AUTO CDC flow:
--   key: course_uuid, the identifier delivered by the source (no hash key);
--   order: change_timestamp, so that an old change arriving late does not overwrite a newer one;
--   deletion: change_type = 'delete' removes the course; the others keep their latest values.
-- The control columns (change_type, change_timestamp, processing_time) drive the change and are
-- left out of the table by COLUMNS * EXCEPT.
-- The expectations only measure.

CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_course (
  CONSTRAINT check_course_uuid  EXPECT (course_uuid IS NOT NULL),
  CONSTRAINT check_course_name  EXPECT (course_name IS NOT NULL),
  CONSTRAINT check_course_value EXPECT (course_value IS NOT NULL AND course_value > 0)
)
COMMENT 'Course catalog: one record per course, with the values of the latest change; deleted courses do not appear.'
TBLPROPERTIES ("quality" = "silver");

CREATE FLOW silver_tb_course_flow AS AUTO CDC INTO workspace.silver.tb_course
FROM STREAM(vw_bronze_tb_course)
KEYS (course_uuid)
APPLY AS DELETE WHEN change_type = 'delete'
SEQUENCE BY change_timestamp
COLUMNS * EXCEPT (change_type, change_timestamp, processing_time)
STORED AS SCD TYPE 1;
