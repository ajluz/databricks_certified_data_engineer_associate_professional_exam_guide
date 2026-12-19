-- Bronze layer: website access events.
-- Source: the website API, delivered as JSON files in the stream/ folder of the landing volume.
-- The path points only to stream/: the generator keeps its state and staging files in
-- landing/_generator_state/, which the pipeline must never read.

CREATE OR REFRESH STREAMING TABLE workspace.bronze.api_data
COMMENT 'Website access events received from the API, exactly as they arrived.'
TBLPROPERTIES ("quality" = "bronze")
AS
SELECT
  current_timestamp() AS processing_time,
  _metadata.file_path AS source_file_name,
  *
FROM STREAM read_files(
  '/Volumes/workspace/bronze/landing/stream/',
  format => 'json'
);
