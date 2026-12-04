CREATE OR REFRESH PRIVATE STREAMING TABLE api_validation (
  CONSTRAINT valid_course EXPECT (
    payload.product_info.product_name IS NULL
    OR payload.product_info.product_name != 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'
  ),
  CONSTRAINT valid_amount EXPECT (
    payload.payment_info.amount IS NULL
    OR payload.payment_info.amount != '0.00'
  ),
  CONSTRAINT valid_payment_method EXPECT (
    payload.payment_info.payment_method IS NULL
    OR payload.payment_info.payment_method != '-----'
  )
)
PARTITIONED BY (is_quarantined)
AS
  SELECT
    *,
    CASE
      WHEN payload.product_info.product_name = 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'
        OR payload.payment_info.payment_method = '-----'
        OR payload.payment_info.amount = '0.00'
        THEN TRUE
      ELSE FALSE
    END AS is_quarantined
  FROM STREAM(vw_api_data);
