CREATE OR REFRESH MATERIALIZED VIEW workspace.gold.dim_codes
  TBLPROPERTIES ("quality" = "gold")
  AS
    SELECT
      md5(concat_ws('|',
        user_source, access_location, payment_method, discount_percentage
      )) AS codes_uuid,
      *
    FROM (
      SELECT DISTINCT
        s.source AS user_source,
        CASE
          WHEN s.source = 'FILE' THEN 'Not applicable'
          ELSE a.access_location
        END AS access_location,
        s.payment_method,
        coalesce(s.discount_percentage, 'Not applicable') AS discount_percentage
      FROM workspace.silver.sales_tb AS s
      CROSS JOIN (
        SELECT DISTINCT access_location FROM workspace.silver.access_tb
      ) AS a
    );
