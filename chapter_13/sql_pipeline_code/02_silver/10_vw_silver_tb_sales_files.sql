CREATE TEMPORARY VIEW vw_silver_tb_sales_files
COMMENT 'Corporate purchases from the files of the partner companies, in the format of tb_sales.'
AS
  SELECT
    md5(concat_ws('||',
        coalesce(company_name, ''),
        coalesce(employee_name, ''),
        coalesce(cast(sale_date AS STRING), ''),
        coalesce(course, '')))                                               AS sale_uuid,
    -- A corporate sale has only a date: it is placed at midnight UTC.
    make_timestamp(year(sale_date), month(sale_date), day(sale_date), 0, 0, 0, 'UTC') AS sale_date,
    -- A corporate purchase has no website access and no payment method.
    CAST(NULL AS BIGINT)                                                     AS access_id,
    md5(concat_ws('||', coalesce(company_name, ''), coalesce(employee_name, ''))) AS user_uuid,
    course                                                                   AS course_name,
    CAST(NULL AS STRING)                                                     AS payment_method,
    CAST(NULL AS INT)                                                        AS installments,
    CAST(NULL AS DECIMAL(9,2))                                               AS installment_amount,
    CAST(list_price - discount_amount AS DECIMAL(9,2))                       AS amount_paid,
    coalesce(discount, '0%')                                                 AS discount_percentage,
    discount_amount,
    'FILE'                                                                   AS source,
    current_timestamp()                                                      AS load_date
  FROM (
    SELECT
      company_name,
      employee_name,
      try_cast(sale_date AS DATE) AS sale_date,
      course,
      discount,
      try_cast(trim(replace(price, '$', '')) AS DECIMAL(9,2))                                  AS list_price,
      CAST(try_cast(replace(coalesce(discount, '0%'), '%', '') AS DECIMAL(5,2)) / 100 AS DECIMAL(5,2)) AS discount_fraction,
      CAST(list_price * discount_fraction AS DECIMAL(9,2))                                     AS discount_amount
    FROM STREAM(vw_bronze_file_data)
    WHERE gender IN ('M', 'F')  -- same rule as check_user_gender
  );
