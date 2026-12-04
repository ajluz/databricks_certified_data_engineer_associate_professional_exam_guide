CREATE TEMPORARY VIEW vw_file_data
  AS
    SELECT * EXCEPT (source_file_name, _rescued_data)
    FROM STREAM(workspace.bronze.file_data);
