-- Silver layer: bronze-silver boundary view of the course catalog (DATABASE source).
-- Delivers the catalog changes without the lineage columns source_file_name and _rescued_data,
-- which belong only to bronze.
-- It also converts course_value to DECIMAL(9,2) and change_timestamp to TIMESTAMP, and adds
-- source and load_date: the AUTO CDC flows of tb_course and, later, of dim_course only read a view
-- by name and do not compute columns.
-- It does not filter, rename, or change any other column.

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
