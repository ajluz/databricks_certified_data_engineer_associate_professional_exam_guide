CREATE TEMPORARY VIEW vw_api_data
  AS
    SELECT * EXCEPT (source_file_name, _rescued_data)
    FROM STREAM(workspace.bronze.api_data);
