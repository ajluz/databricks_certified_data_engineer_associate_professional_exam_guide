-- Bronze layer: corporate purchases.
-- Source: partner companies, delivered as CSV files in the files/ folder of the landing volume.

CREATE OR REFRESH STREAMING TABLE workspace.bronze.file_data
COMMENT 'Corporate purchases sent by partner companies, exactly as they arrived.'
TBLPROPERTIES ("quality" = "bronze")
AS
SELECT
  current_timestamp() AS processing_time,
  _metadata.file_path AS source_file_name,
  *
FROM STREAM read_files(
  '/Volumes/workspace/bronze/landing/files/',
  format => 'csv',
  header => true,
  sep => ','
);
