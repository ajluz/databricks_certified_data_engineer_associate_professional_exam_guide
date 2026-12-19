-- Gold layer: view of the AUTO CDC flow of dim_course.
-- Reads the catalog changes through vw_bronze_tb_course, not through silver.tb_course: SCD Type 2
-- needs the change events, and tb_course keeps only the latest version.
-- sk_course: xxhash64 of course_uuid and change_timestamp with the sign bit cleared. One key per
-- version, which never changes and is never negative; negative keys are reserved for the members.
-- A key made only of course_uuid would give every version of a course the same key, and the facts
-- could not tell the 99.90 version from the 79.90 version. A key made of the name and the price
-- would repeat when a price returns to an earlier value. The change timestamp makes each version
-- distinct, and it is deterministic: reprocessing the same change gives the same key.
-- source and processing_time are left out.
-- change_type and change_timestamp only drive the flow, which excludes them from the dimension.
-- No filter and no rule on the feed.

CREATE TEMPORARY VIEW vw_gold_dim_course_course_data
COMMENT 'Course catalog changes with the surrogate key of each version, in the format of the AUTO CDC flow of dim_course.'
AS
SELECT
  xxhash64(course_uuid, change_timestamp) & 9223372036854775807 AS sk_course,
  course_uuid,
  course_name,
  course_level,
  course_value,
  load_date,
  change_type,
  change_timestamp
FROM STREAM(vw_bronze_tb_course);
