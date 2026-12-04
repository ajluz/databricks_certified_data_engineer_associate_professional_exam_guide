CREATE OR REFRESH STREAMING TABLE workspace.silver.quarantine_tb
  TBLPROPERTIES ("quality" = "silver")
  AS
    SELECT *
    FROM STREAM(api_validation)
    WHERE is_quarantined = TRUE;
