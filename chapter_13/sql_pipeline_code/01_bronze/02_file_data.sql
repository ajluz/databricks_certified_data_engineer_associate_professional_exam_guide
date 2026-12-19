CREATE OR REFRESH STREAMING TABLE workspace.bronze.file_data
COMMENT 'Corporate purchases sent by partner companies, exactly as they arrived.'
TBLPROPERTIES ("quality" = "bronze")
AS
  SELECT
    current_timestamp() AS processing_time,
    _metadata.file_path AS source_file_name,
    *
  -- Auto Loader: each update reads only the CSV files that arrived since the last one.
  FROM STREAM read_files(
    '/Volumes/workspace/bronze/landing/files/',
    format => 'csv',
    header => true,
    sep => ','
  );
