CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_quarantine (
  CONSTRAINT violated_rule_recorded EXPECT (size(violated_rules) > 0)
)
COMMENT 'Quarantine of the API events rejected by the validation, unchanged, with the violated rules.'
TBLPROPERTIES ("quality" = "silver")
AS
  SELECT
    *,
    current_timestamp() AS quarantine_load_date
  FROM STREAM(workspace.silver.temp_tb_api_validation)
  -- Only the rejected events; the valid ones go on to tb_access, tb_user, and tb_sales.
  WHERE is_invalid_record;
