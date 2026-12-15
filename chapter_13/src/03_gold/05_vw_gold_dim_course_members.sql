-- Gold layer: default members of dim_course.
-- Unknown (-1) and Not applicable (-2), for facts whose course is missing or does not apply.
-- Their change_timestamp is 1900-01-01: the members are valid for any fact date, and no course
-- event closes them.
-- An AUTO CDC flow reads only streaming sources, so the view reads the stream of the catalog
-- (vw_bronze_tb_course). The stream of the catalog only triggers the emission; the course rows are
-- not used.
-- Read only once by gold_dim_course_members_flow (AUTO CDC ONCE), which then stays idle.
-- Same columns, in the same order, as vw_gold_dim_course_course_data.

CREATE TEMPORARY VIEW vw_gold_dim_course_members
COMMENT 'Default members of dim_course, Unknown (-1) and Not applicable (-2), in the format of the AUTO CDC flow.'
AS
SELECT m.*
FROM STREAM(vw_bronze_tb_course) AS c
CROSS JOIN (
  SELECT CAST(-1 AS BIGINT) AS sk_course, '-1' AS course_uuid,
         'Unknown' AS course_name, 'Unknown' AS course_level,
         CAST(NULL AS DECIMAL(9,2)) AS course_value, current_timestamp() AS load_date,
         'insert' AS change_type, TIMESTAMP'1900-01-01' AS change_timestamp
  UNION ALL
  SELECT CAST(-2 AS BIGINT), '-2', 'Not applicable', 'Not applicable',
         CAST(NULL AS DECIMAL(9,2)), current_timestamp(), 'insert', TIMESTAMP'1900-01-01'
) AS m;
