CREATE TEMPORARY VIEW vw_course_data
  AS
    SELECT
      course_uuid,
      course_name,
      course_level,
      CAST(course_value AS DECIMAL(9,2)) AS course_value,
      change_type,
      CAST(change_timestamp AS TIMESTAMP) AS change_timestamp,
      'DATABASE' AS source
    FROM STREAM(workspace.bronze.course_data);
