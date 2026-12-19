CREATE OR REFRESH MATERIALIZED VIEW workspace.gold.dim_codes
COMMENT 'Junk dimension: one row per possible combination of source, access location, payment method, and discount percentage, with a stable surrogate key and the members -1 and -2.'
TBLPROPERTIES ("quality" = "gold")
AS
  -- Every combination of the distinct values of each code; a FILE sale has no access or payment method.
  WITH combinations AS (
    SELECT DISTINCT
      s.user_source,
      CASE WHEN s.user_source = 'FILE' THEN 'Not applicable' ELSE l.access_location END AS access_location,
      CASE WHEN s.user_source = 'FILE' THEN 'Not applicable' ELSE p.payment_method END AS payment_method,
      d.discount_percentage
    FROM (
      SELECT DISTINCT 
        source AS user_source 
      FROM workspace.silver.tb_sales
    ) AS s
    CROSS JOIN (
      SELECT DISTINCT 
        access_location 
      FROM workspace.silver.tb_access
      UNION 
      SELECT 'Unknown'
    ) AS l
    CROSS JOIN (
      SELECT DISTINCT 
        coalesce(payment_method, 'Unknown') AS payment_method
      FROM workspace.silver.tb_sales
    ) AS p
    CROSS JOIN (
      SELECT DISTINCT 
        coalesce(discount_percentage, 'Not applicable') AS discount_percentage
      FROM workspace.silver.tb_sales
    ) AS d
  )
  SELECT
    xxhash64(user_source, access_location, payment_method, discount_percentage)
      & 9223372036854775807 AS sk_codes,
    user_source,
    access_location,
    payment_method,
    discount_percentage,
    current_timestamp() AS load_date
  FROM combinations
  -- Default members.
  UNION ALL
  SELECT CAST(-1 AS BIGINT), 'Unknown', 'Unknown', 'Unknown', 'Unknown', current_timestamp()
  UNION ALL
  SELECT CAST(-2 AS BIGINT), 'Not applicable', 'Not applicable', 'Not applicable', 'Not applicable', current_timestamp();
