-- Silver layer: view of the flow from the API source to tb_sales.
-- Reads only the valid events of temp_tb_api_validation that carry a payment
-- (is_invalid_record = false and payload.payment_info filled in) and delivers exactly the
-- 13 columns of tb_sales. A product interaction without payment_info is not a purchase.
-- An event whose access tb_access drops (IP 999.999.999.999, check_access_ip_address) is left out
-- with the same condition: the event leaves the silver layer as a whole, so no sale remains without
-- its access, and fact_sales and obt_access count the same website sales.
-- access_id is the source identifier of the access: one access has at most one purchase, so it
-- also identifies the sale (sale_uuid) and finds the access in tb_access.
-- user_uuid uses the same expression as tb_access and tb_user; course_name is the name of the
-- course in the event, resolved by the gold layer to the version valid at the sale.
-- Amounts in DECIMAL, following the rounding sequence of the source:
--   list_price: the price of the course, '$ 99.90' -> 99.90;
--   discount_amount = list_price x discount, rounded to cents (the API sends the discount as a
--     fraction, 0.05 = 5%, so it is not divided by 100);
--   amount_paid = payment_info.amount, the amount charged by the source. It is never rebuilt as
--     installments x installment_amount: each installment is rounded to cents, so the product
--     can differ from the amount charged (94.90 in 3 installments of 31.63 = 94.89).
-- Without a discount, discount_percentage = '0%' and discount_amount = 0.00.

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
);
