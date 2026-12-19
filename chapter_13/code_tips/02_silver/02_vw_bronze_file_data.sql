CREATE TEMPORARY VIEW vw_bronze_file_data
COMMENT 'Corporate purchases from bronze, without source_file_name and _rescued_data.'
AS
  SELECT
    * EXCEPT (source_file_name, _rescued_data)
  FROM STREAM(workspace.bronze.file_data);
