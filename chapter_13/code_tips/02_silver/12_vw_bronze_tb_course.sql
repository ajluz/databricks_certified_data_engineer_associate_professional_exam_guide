-- The course changes with their types, read by tb_course (SCD Type 1) and dim_course (SCD Type 2).
CREATE TEMPORARY VIEW vw_bronze_tb_course
COMMENT 'Course catalog changes from bronze, without source_file_name and _rescued_data, with the price in DECIMAL, the change timestamp in TIMESTAMP, source, and load_date.'
AS
SELECT
  * EXCEPT (source_file_name, _rescued_data, course_value, change_timestamp),
  CAST(course_value AS DECIMAL(9,2))   AS course_value,
  CAST(change_timestamp AS TIMESTAMP)  AS change_timestamp,
  'DATABASE'                           AS source,
  current_timestamp()                  AS load_date
FROM STREAM(workspace.bronze.course_data);
