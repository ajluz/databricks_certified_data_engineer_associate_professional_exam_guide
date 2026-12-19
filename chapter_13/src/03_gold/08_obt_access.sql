-- Gold layer: one-big-table of website accesses (obt_access).
-- Grain: one row per access_location, ip_address, and access date; the quantities are summed over
-- the accesses of each combination.
-- Sources: silver.tb_access (accesses), silver.tb_sales (website sales, by access_id), and
-- gold.dim_date (calendar). fact_sales is not used: it does not keep the access.
-- Left joins from the accesses: no access is lost when looking up sales or the calendar.
-- The measures stay defined in their own datasets; this table only counts them.
-- qty_user counts the accesses with an identified user.
-- qty_sold counts the website sales linked to the accesses; FILE sales are not included. Every
-- website sale has its access in tb_access, so the total of qty_sold equals the API sales of
-- fact_sales.

CREATE OR REFRESH MATERIALIZED VIEW workspace.gold.obt_access
COMMENT 'One-big-table of website accesses by location, address, and day, with the calendar and the quantities of accesses, users, and sales.'
TBLPROPERTIES ("quality" = "gold")
AS
-- Sales are counted per access before the join, so that an access with more than one sale is not
-- repeated.
WITH sales_per_access AS (
  SELECT access_id, count(*) AS qty_sales
  FROM workspace.silver.tb_sales
  WHERE source = 'API' AND access_id IS NOT NULL
  GROUP BY access_id
),
-- Accesses grouped by location, address, and day.
accesses AS (
  SELECT
    a.access_location,
    a.ip_address,
    CAST(a.access_timestamp AS DATE) AS access_date,
    count(*) AS qty_access,
    count_if(a.user_uuid IS NOT NULL) AS qty_user,
    coalesce(sum(s.qty_sales), 0) AS qty_sold
  FROM workspace.silver.tb_access AS a
  LEFT JOIN sales_per_access AS s
    ON s.access_id = a.access_id
  GROUP BY a.access_location, a.ip_address, CAST(a.access_timestamp AS DATE)
)
SELECT
  x.access_location,
  x.ip_address,
  x.access_date,
  d.year,
  d.month,
  d.month_name,
  d.day_of_month,
  d.weekday_name,
  d.day_of_week,
  d.is_weekday,
  d.day_of_year,
  d.is_last_day_of_month,
  d.week_of_year,
  d.semester,
  d.quarter,
  d.bimester,
  x.qty_access,
  x.qty_user,
  x.qty_sold
FROM accesses AS x
LEFT JOIN workspace.gold.dim_date AS d
  ON d.full_date = x.access_date;
