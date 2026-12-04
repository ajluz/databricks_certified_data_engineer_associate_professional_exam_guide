CREATE OR REFRESH MATERIALIZED VIEW workspace.gold.access_obt
  TBLPROPERTIES ("quality" = "gold")
  AS
    SELECT
      a.access_location,
      a.ip_address,
      d.full_date,
      d.year,
      d.month_name,
      d.month,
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
      1 AS qty_access,
      CASE WHEN a.user_uuid IS NOT NULL THEN 1 ELSE 0 END AS qty_user,
      CASE WHEN s.installment_amount IS NOT NULL THEN 1 ELSE 0 END AS qty_sold
    FROM workspace.silver.access_tb AS a
    JOIN workspace.gold.dim_date AS d
      ON CAST(a.access_timestamp AS DATE) = d.full_date
    LEFT JOIN workspace.silver.sales_tb AS s
      ON a.access_uuid = s.access_uuid;
