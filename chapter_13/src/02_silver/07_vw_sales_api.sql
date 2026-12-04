CREATE TEMPORARY VIEW vw_sales_api
  AS
    SELECT
      CAST(access_date AS TIMESTAMP) AS sale_date,
      md5(concat(
        CAST(access_date AS TIMESTAMP),
        ip_address,
        CASE
          WHEN access_point IN ('iphone', 'android') THEN 'Mobile'
          WHEN access_point IN ('chrome', 'safari', 'firefox') THEN 'Desktop'
          ELSE 'unknown'
        END
      )) AS access_uuid,
      md5(concat(
        CAST(access_date AS TIMESTAMP),
        payload.user_info.name
      )) AS user_uuid,
      md5(payload.product_info.product_name) AS course_uuid,
      payload.payment_info.payment_method,
      CAST(payload.payment_info.installments AS INT) AS installments,
      CAST(payload.payment_info.installment_amount AS DECIMAL(9,2)) AS installment_amount,
      CAST(
        payload.payment_info.installments * payload.payment_info.installment_amount
        AS DECIMAL(9,2)
      ) AS amount_paid,
      concat(CAST(payload.payment_info.discount * 100 AS INT), '%') AS discount_percentage,
      CAST(
        replace(substr(payload.product_info.price, 4), ',', '.') * payload.payment_info.discount
        AS DECIMAL(9,2)
      ) AS discount_amount,
      'API' AS source,
      current_timestamp() AS load_date
    FROM STREAM(api_validation)
    WHERE payload.payment_info IS NOT NULL
      AND is_quarantined = FALSE;
