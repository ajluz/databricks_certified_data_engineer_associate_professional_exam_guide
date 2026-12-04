CREATE OR REFRESH STREAMING TABLE workspace.bronze.course_data
  TBLPROPERTIES ("quality" = "bronze")
  AS
    SELECT
      current_timestamp() AS processing_time,
      _metadata.file_path AS source_file_name,
      *
    FROM STREAM read_files(
      "/Volumes/workspace/bronze/landing/database/",
      format => "csv",
      header => true,
      sep => ",",
      inferColumnTypes => false
    );
