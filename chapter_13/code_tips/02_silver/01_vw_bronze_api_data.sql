CREATE TEMPORARY VIEW vw_bronze_api_data
COMMENT 'API events from bronze, without source_file_name and _rescued_data.'
AS
  SELECT
    * EXCEPT (source_file_name, _rescued_data)
  FROM STREAM(workspace.bronze.api_data);
