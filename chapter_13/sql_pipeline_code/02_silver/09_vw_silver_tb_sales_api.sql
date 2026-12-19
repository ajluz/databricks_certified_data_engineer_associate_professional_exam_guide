CREATE TEMPORARY VIEW vw_silver_tb_sales_api
COMMENT 'Sales from the valid API events with a payment, in the format of tb_sales.'
AS
  SELECT
    md5(concat_ws('||', 'API', CAST(access_id AS STRING)))                    AS sale_uuid,
    access_timestamp                                                         AS sale_date,
    access_id,
    user_uuid,
    course_name,
    payload.payment_info.payment_method                                      AS payment_method,
    try_cast(payload.payment_info.installments AS INT)                       AS installments,
    CAST(payload.payment_info.installment_amount AS DECIMAL(9,2))            AS installment_amount,
    CAST(payload.payment_info.amount AS DECIMAL(9,2))                        AS amount_paid,
    concat(CAST(discount_fraction * 100 AS INT), '%')                        AS discount_percentage,
    discount_amount,
    'API'                                                                    AS source,
    current_timestamp()                                                      AS load_date
  -- Inner query: the values used more than once (timestamp, user key, list price, discount).
  FROM (
    SELECT
      access_id,
      payload,
      try_to_timestamp(access_date) AS access_timestamp,
      CASE WHEN payload.user_info.name IS NOT NULL
          THEN md5(concat_ws('||', coalesce(cast(try_to_timestamp(access_date) AS STRING), ''), payload.user_info.name))
      END AS user_uuid,
      payload.product_info.product_name AS course_name,
      try_cast(trim(replace(payload.product_info.price, '$', '')) AS DECIMAL(9,2)) AS list_price,
      CAST(coalesce(payload.payment_info.discount, 0) AS DECIMAL(5,2))             AS discount_fraction,
      CAST(list_price * discount_fraction AS DECIMAL(9,2))                         AS discount_amount
    FROM STREAM(workspace.silver.temp_tb_api_validation)
    WHERE NOT is_invalid_record
      AND payload.payment_info IS NOT NULL
      AND (ip_address IS NULL OR ip_address != '999.999.999.999')  -- same rule as check_access_ip_address
      AND (payload.user_info.name IS NULL OR payload.user_info.gender IN ('M', 'F'))  -- same rule as check_user_gender
  );
