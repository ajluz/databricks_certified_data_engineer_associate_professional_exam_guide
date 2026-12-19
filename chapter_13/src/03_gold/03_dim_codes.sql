-- Gold layer: junk dimension of the sale codes (dim_codes). SCD Type 1.
-- Grain: each possible combination of user_source, access_location, payment_method, and
-- discount_percentage.
-- Built from four lists of values, crossed with one another:
--   source, payment method, and discount: distinct values of silver.tb_sales;
--   access location: distinct values of silver.tb_access, plus 'Unknown'.
-- The lists are crossed, never the tables: crossing the tables would multiply the sales by the
-- accesses before the DISTINCT.
-- Rules:
--   FILE source -> access_location and payment_method 'Not applicable': a corporate purchase does
--     not go through the website, and the file does not send a payment method;
--   API sale without a payment method -> 'Unknown' (it applies, but it is missing);
--   API sale whose access is not in tb_access -> access_location 'Unknown'. The silver layer keeps
--     every website sale with its access, so no sale uses it today; the combination stays so that
--     the inner join of the fact never loses such a sale;
--   empty discount -> 'Not applicable'.
-- Key: xxhash64 of the four codes with the sign bit cleared. It is deterministic, so it is never
-- reassigned, even when the view is recomputed; it is not an identity column, which materialized
-- views do not support. The members are -1 (Unknown) and -2 (Not applicable).
-- Facts resolve sk_codes by an inner join on the same four codes, computed by the same rules;
-- every combination is here, so every sale finds its row.

CREATE OR REFRESH MATERIALIZED VIEW workspace.gold.dim_codes
COMMENT 'Junk dimension: one row per possible combination of source, access location, payment method, and discount percentage, with a stable surrogate key and the members -1 and -2.'
TBLPROPERTIES ("quality" = "gold")
AS
WITH sources AS (
  SELECT DISTINCT source AS user_source
  FROM workspace.silver.tb_sales
),
-- Unknown: website sale without an access in tb_access (none today; see the rules above).
access_locations AS (
  SELECT DISTINCT access_location
  FROM workspace.silver.tb_access
  UNION
  SELECT 'Unknown'
),
payment_methods AS (
  SELECT DISTINCT coalesce(payment_method, 'Unknown') AS payment_method
  FROM workspace.silver.tb_sales
),
discount_percentages AS (
  SELECT DISTINCT coalesce(discount_percentage, 'Not applicable') AS discount_percentage
  FROM workspace.silver.tb_sales
),
-- Crosses the lists of values, not the tables.
combinations AS (
  SELECT DISTINCT
    s.user_source,
    CASE WHEN s.user_source = 'FILE' THEN 'Not applicable' ELSE l.access_location END AS access_location,
    CASE WHEN s.user_source = 'FILE' THEN 'Not applicable' ELSE p.payment_method END AS payment_method,
    d.discount_percentage
  FROM sources AS s
  CROSS JOIN access_locations AS l
  CROSS JOIN payment_methods AS p
  CROSS JOIN discount_percentages AS d
)
SELECT
  -- Deterministic: the same combination always has the same key.
  xxhash64(user_source, access_location, payment_method, discount_percentage)
    & 9223372036854775807 AS sk_codes,
  user_source,
  access_location,
  payment_method,
  discount_percentage,
  current_timestamp() AS load_date
FROM combinations

-- Members, for facts whose codes are missing or do not apply. A member never matches a
-- combination, because the user_source of a combination is always API or FILE.
UNION ALL
SELECT CAST(-1 AS BIGINT), 'Unknown', 'Unknown', 'Unknown', 'Unknown',
       current_timestamp()
UNION ALL
SELECT CAST(-2 AS BIGINT), 'Not applicable', 'Not applicable', 'Not applicable', 'Not applicable',
       current_timestamp();
