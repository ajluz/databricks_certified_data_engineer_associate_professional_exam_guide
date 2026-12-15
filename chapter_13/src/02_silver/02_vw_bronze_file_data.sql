-- Silver layer: bronze-silver boundary view of the FILE source (corporate purchases).
-- Delivers the bronze purchases without the lineage columns source_file_name and _rescued_data,
-- which belong only to bronze. It does not filter, convert, or apply rules.

CREATE TEMPORARY VIEW vw_bronze_file_data
COMMENT 'Corporate purchases from bronze, without source_file_name and _rescued_data.'
AS
SELECT
  * EXCEPT (source_file_name, _rescued_data)
FROM STREAM(workspace.bronze.file_data);
