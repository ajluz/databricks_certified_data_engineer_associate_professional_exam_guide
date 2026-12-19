CREATE OR REFRESH STREAMING TABLE workspace.gold.fact_sales
COMMENT 'Sales fact: one row per sale of silver.tb_sales, with the keys of date, codes, course, and user, and the measures discount_amount and amount_paid.'
TBLPROPERTIES ("quality" = "gold")
AS
-- One row per sale, read from the stream of tb_sales. The LEFT JOIN starts from the sales.
-- Same rules as dim_codes.
WITH sales AS (
  SELECT
    s.sale_date,
    s.user_uuid,
    s.course_name,
    s.discount_amount,
    s.amount_paid,
    s.source AS user_source,
    CASE WHEN s.source = 'FILE' THEN 'Not applicable'
         ELSE coalesce(a.access_location, 'Unknown') END AS access_location,
    CASE WHEN s.source = 'FILE' THEN 'Not applicable'
         ELSE coalesce(s.payment_method, 'Unknown') END AS payment_method,
    coalesce(s.discount_percentage, 'Not applicable') AS discount_percentage
  FROM STREAM(workspace.silver.tb_sales) AS s
  LEFT JOIN workspace.silver.tb_access AS a
    ON s.source = 'API' AND a.access_id = s.access_id
),
-- Versions of the courses, without the members. Each version is valid from its __START_AT until
-- the start of the next version of the same course.
course_versions AS (
  SELECT sk_course, course_uuid, course_name, __START_AT AS valid_from,
         lead(__START_AT) OVER (PARTITION BY course_uuid ORDER BY __START_AT) AS next_valid_from,
         min(__START_AT) OVER (PARTITION BY course_uuid) AS first_valid_from
  FROM workspace.gold.dim_course
  WHERE sk_course > 0
)
SELECT
  d.sk_date,
  c.sk_codes,
  k.sk_course,
  u.sk_user,
  s.discount_amount,
  s.amount_paid
FROM sales AS s
-- Inner joins: every sale finds its row in each dimension.
JOIN workspace.gold.dim_date AS d
  ON d.full_date = CAST(s.sale_date AS DATE)
JOIN workspace.gold.dim_codes AS c
  ON c.user_source = s.user_source
 AND c.access_location = s.access_location
 AND c.payment_method = s.payment_method
 AND c.discount_percentage = s.discount_percentage
JOIN course_versions AS k
  ON k.course_name = s.course_name
 AND (
       (k.valid_from <= s.sale_date AND (k.next_valid_from IS NULL OR s.sale_date < k.next_valid_from))
    -- A sale before the first version of the course uses that first version.
    OR (s.sale_date < k.first_valid_from AND k.valid_from = k.first_valid_from)
     )
JOIN workspace.gold.dim_user AS u
  ON u.user_uuid = s.user_uuid;
