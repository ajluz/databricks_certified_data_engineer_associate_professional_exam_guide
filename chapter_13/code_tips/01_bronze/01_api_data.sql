CREATE OR REFRESH STREAMING TABLE workspace.bronze.api_data
COMMENT 'Website access events received from the API, exactly as they arrived.'
TBLPROPERTIES ("quality" = "bronze")
AS
  SELECT
    current_timestamp() AS processing_time,
    _metadata.file_path AS source_file_name,
    *
  -- Auto Loader: each update reads only the JSON files that arrived since the last one.
  FROM STREAM read_files(
    '/Volumes/workspace/bronze/landing/stream/',
    format => 'json'
  );
