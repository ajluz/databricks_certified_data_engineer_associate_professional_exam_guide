-- Silver layer: view of the flow from the FILE source to tb_sales.
-- Reads the corporate purchases of vw_bronze_file_data and delivers exactly the 13 columns of
-- tb_sales.
-- A corporate purchase does not go through the website: it has no access (access_id NULL), and
-- the file sends neither the payment method nor the installments. These columns stay NULL: the
-- source does not provide them, and the gold layer shows them as Not applicable.
-- user_uuid uses the same text as 07_vw_silver_tb_user_files.sql; course_name is the name of the
-- course in the file, resolved by the gold layer to the version valid at the sale date.
-- sale_date: the file sends only a calendar date, read as midnight UTC, the same instant the
-- generator uses to pick the catalog version of the sale.
-- The list price ('$ 99.90') and the discount ('5%') arrive as text and become DECIMAL in the
-- inner query as list_price, a new name: an alias equal to the source column (price) would be
-- resolved to the source text, not to the parsed number. The percentage becomes a fraction
-- (5% -> 0.05), discount_amount is rounded to cents, and amount_paid = list_price -
-- discount_amount. A malformed price stays NULL, never 0.00, and check_amount_paid in tb_sales
-- counts it.

CREATE TEMPORARY VIEW vw_silver_tb_sales_files
COMMENT 'Corporate purchases from the files of the partner companies, in the format of tb_sales.'
AS
SELECT
  md5(concat_ws('||',
      coalesce(company_name, ''),
      coalesce(employee_name, ''),
      coalesce(cast(sale_date AS STRING), ''),
      coalesce(course, '')))                                               AS sale_uuid,
  make_timestamp(year(sale_date), month(sale_date), day(sale_date), 0, 0, 0, 'UTC') AS sale_date,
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
);
