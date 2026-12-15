-- Silver layer: quarantine of the API events.
-- Receives the rows of temp_tb_api_validation with is_invalid_record = true, with every column of
-- the validation (event, violated_rules, flag, source, load_date), so that the problem is easy to
-- identify, and adds quarantine_load_date.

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
WHERE is_invalid_record;
