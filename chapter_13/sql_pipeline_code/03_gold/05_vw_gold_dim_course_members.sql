CREATE TEMPORARY VIEW vw_gold_dim_course_members
COMMENT 'Default members of dim_course, Unknown (-1) and Not applicable (-2), in the format of the AUTO CDC flow.'
AS
  -- AUTO CDC reads only streams, so the members are emitted with the stream of the catalog;
  -- the course rows are not used.
  SELECT m.*
  FROM STREAM(vw_bronze_tb_course) AS c
  CROSS JOIN (
    -- 1900-01-01: valid for any sale date, and no course change closes it.
    SELECT CAST(-1 AS BIGINT) AS sk_course, '-1' AS course_uuid,
           'Unknown' AS course_name, 'Unknown' AS course_level,
           CAST(NULL AS DECIMAL(9,2)) AS course_value, current_timestamp() AS load_date,
           'insert' AS change_type, TIMESTAMP'1900-01-01' AS change_timestamp
    UNION ALL
    SELECT CAST(-2 AS BIGINT), '-2', 'Not applicable', 'Not applicable',
           CAST(NULL AS DECIMAL(9,2)), current_timestamp(), 'insert', TIMESTAMP'1900-01-01'
  ) AS m;
