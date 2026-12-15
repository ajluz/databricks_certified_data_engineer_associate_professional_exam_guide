-- Silver layer: the single validation of the API source, at the bronze-silver boundary.
-- Reads the boundary view vw_bronze_api_data. The expectations only measure the violations;
-- no row is dropped here.
-- is_invalid_record = true goes to tb_quarantine; false goes to the conformed tables.
-- A purchase with amount 0.00 is invalid. The amount is compared as a number, so the rule does
-- not depend on the type that Auto Loader inferred for it in bronze.

CREATE OR REFRESH PRIVATE STREAMING TABLE workspace.silver.temp_tb_api_validation (
  CONSTRAINT invalid_course         EXPECT (payload.product_info.product_name IS NULL OR payload.product_info.product_name != 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'),
  CONSTRAINT invalid_amount         EXPECT (payload.payment_info.amount IS NULL OR CAST(payload.payment_info.amount AS DECIMAL(9,2)) != 0),
  CONSTRAINT invalid_payment_method EXPECT (payload.payment_info.payment_method IS NULL OR payload.payment_info.payment_method != '-----')
)
PARTITIONED BY (is_invalid_record)
COMMENT 'Validated API events: each event of the boundary view, unchanged, with the violated rules and the is_invalid_record flag.'
TBLPROPERTIES ("quality" = "silver")
AS
SELECT
  *,
  filter(
    array(
      CASE WHEN NOT (payload.product_info.product_name IS NULL OR payload.product_info.product_name != 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx') THEN 'invalid_course' END,
      CASE WHEN NOT (payload.payment_info.amount IS NULL OR CAST(payload.payment_info.amount AS DECIMAL(9,2)) != 0) THEN 'invalid_amount' END,
      CASE WHEN NOT (payload.payment_info.payment_method IS NULL OR payload.payment_info.payment_method != '-----') THEN 'invalid_payment_method' END
    ),
    r -> r IS NOT NULL
  ) AS violated_rules,
  size(violated_rules) > 0 AS is_invalid_record,
  'API' AS source,
  current_timestamp() AS load_date
FROM STREAM(vw_bronze_api_data);
