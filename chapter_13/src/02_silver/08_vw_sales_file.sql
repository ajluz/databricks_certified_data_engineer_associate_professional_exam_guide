CREATE TEMPORARY VIEW vw_sales_file
  AS
    SELECT
      CAST(sale_date AS TIMESTAMP) AS sale_date,
      CAST(NULL AS STRING) AS access_uuid,
      md5(concat(company_name, employee_name)) AS user_uuid,
      md5(course) AS course_uuid,
      'pix' AS payment_method,
      1 AS installments,
      CAST(
        replace(substr(price, 4), ',', '.')
        - replace(substr(price, 4), ',', '.') * (replace(discount, '%', '') / 100)
        AS DECIMAL(9,2)
      ) AS installment_amount,
      CAST(
        replace(substr(price, 4), ',', '.')
        - replace(substr(price, 4), ',', '.') * (replace(discount, '%', '') / 100)
        AS DECIMAL(9,2)
      ) AS amount_paid,
      discount AS discount_percentage,
      CAST(
        replace(substr(price, 4), ',', '.') * (replace(discount, '%', '') / 100)
        AS DECIMAL(9,2)
      ) AS discount_amount,
      'FILE' AS source,
      current_timestamp() AS load_date
    FROM STREAM(vw_file_data);
