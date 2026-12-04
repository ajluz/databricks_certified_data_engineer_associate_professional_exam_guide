CREATE OR REFRESH MATERIALIZED VIEW workspace.gold.fact_sales
  TBLPROPERTIES ("quality" = "gold")
  AS
    WITH sales AS (
      SELECT
        s.source AS user_source,
        CASE
          WHEN s.source = 'FILE' THEN 'Not applicable'
          ELSE a.access_location
        END AS access_location,
        s.payment_method,
        coalesce(s.discount_percentage, 'Not applicable') AS discount_percentage,
        s.sale_date,
        s.course_uuid,
        s.user_uuid,
        s.discount_amount,
        s.amount_paid
      FROM workspace.silver.sales_tb AS s
      LEFT JOIN workspace.silver.access_tb AS a
        ON s.access_uuid = a.access_uuid
    )
    SELECT
      d.sk_date,
      c.codes_uuid,
      s.course_uuid,
      s.user_uuid,
      s.discount_amount,
      s.amount_paid
    FROM sales AS s
    JOIN workspace.gold.dim_codes AS c
      ON s.user_source = c.user_source
      AND s.access_location = c.access_location
      AND s.payment_method = c.payment_method
      AND s.discount_percentage = c.discount_percentage
    JOIN workspace.gold.dim_date AS d
      ON d.full_date = CAST(s.sale_date AS DATE)
    JOIN workspace.gold.dim_course AS dc
      ON dc.course_uuid = s.course_uuid AND dc.__END_AT IS NULL
    JOIN workspace.gold.dim_user AS u
      ON u.user_uuid = s.user_uuid;
