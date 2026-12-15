-- Gold layer: sales fact (fact_sales).
-- Grain: one sale of silver.tb_sales. Measures discount_amount and amount_paid, both additive.
-- Streaming table over STREAM(silver.tb_sales), which only receives inserts (append flows): each
-- sale is processed only once. The dimensions and tb_access are read without STREAM
-- (stream-static joins), with the stream on the left.
-- Dimension keys:
--   sk_date: dim_date.full_date = day of sale_date. dim_date is the calendar maintained by the
--     setup, which extends it whenever the generated events go beyond it, so every sale finds its
--     day; it is the only inner join;
--   sk_codes: dim_codes with the four codes of the sale, by the rules of dim_codes, which contains
--     every combination; a FILE sale has neither an access nor a payment method: Not applicable;
--   sk_course: the version of the course valid at the sale (see below);
--   sk_user: dim_user.user_uuid.
-- Codes, course, and user use LEFT JOIN with -1 (Unknown) when there is no match: a sale must not
-- disappear from the fact because one of its dimensions could not be resolved.
-- The access is also a LEFT JOIN from the sales: only accesses that ended in a purchase are read,
-- and FILE sales and website sales without an access (dropped from tb_access by its IP rule)
-- stay in the fact.
-- The keys are resolved once, when the sale is processed, after the dimensions of the same update
-- finish loading. A dimension row that arrived in a later update would not change the sale,
-- which would keep -1; the row count checked after each load would show it.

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
  coalesce(c.sk_codes, -1) AS sk_codes,
  coalesce(k.sk_course, -1) AS sk_course,
  coalesce(u.sk_user, -1) AS sk_user,
  s.discount_amount,
  s.amount_paid
FROM sales AS s
JOIN workspace.gold.dim_date AS d
  ON d.full_date = CAST(s.sale_date AS DATE)
LEFT JOIN workspace.gold.dim_codes AS c
  ON c.user_source = s.user_source
 AND c.access_location = s.access_location
 AND c.payment_method = s.payment_method
 AND c.discount_percentage = s.discount_percentage
-- Point-in-time resolution: a historical sale is attached to the version of the course that was
-- valid when it happened, never only to the current version (__END_AT IS NULL). A Lakehouse sale
-- at 99.90 keeps the 99.90 version after the price changes to 79.90, and the sales of a deleted
-- course keep its last version.
-- The sale carries the name of the course, not its UUID: the name finds the course, and the
-- interval finds the version. The interval is half-open ([valid_from, next_valid_from)), so a
-- sale matches at most one version. It uses the event time of the sale, never the time its file
-- arrived: a corporate file delivered after a price change still resolves its sales by their own
-- dates.
-- After a deletion, the last closed version stays valid; a sale before the first version uses the
-- first version.
LEFT JOIN course_versions AS k
  ON k.course_name = s.course_name
 AND (
       (k.valid_from <= s.sale_date AND (k.next_valid_from IS NULL OR s.sale_date < k.next_valid_from))
    OR (s.sale_date < k.first_valid_from AND k.valid_from = k.first_valid_from)
     )
LEFT JOIN workspace.gold.dim_user AS u
  ON u.user_uuid = s.user_uuid;
