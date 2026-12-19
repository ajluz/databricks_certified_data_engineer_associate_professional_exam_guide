CREATE TEMPORARY VIEW vw_gold_dim_course_course_data
COMMENT 'Course catalog changes with the surrogate key of each version, in the format of the AUTO CDC flow of dim_course.'
AS
  SELECT
    -- One key per version: hash of the course and the moment the version starts.
    xxhash64(course_uuid, change_timestamp) & 9223372036854775807 AS sk_course,
    course_uuid,
    course_name,
    course_level,
    course_value,
    load_date,
    change_type,
    change_timestamp
  FROM STREAM(vw_bronze_tb_course);
