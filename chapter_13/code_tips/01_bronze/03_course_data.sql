CREATE OR REFRESH STREAMING TABLE workspace.bronze.course_data
COMMENT 'Changes to the course catalog (insert, update, delete), exactly as they arrived.'
TBLPROPERTIES ("quality" = "bronze")
AS
  SELECT
    current_timestamp() AS processing_time,
    _metadata.file_path AS source_file_name,
    *
  -- Auto Loader: each update reads only the change files of the course database that arrived since the last one.
  FROM STREAM read_files(
    '/Volumes/workspace/bronze/landing/database/',
    format => 'csv',
    header => true,
    sep => ','
  );
