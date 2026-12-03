CREATE OR REPLACE MATERIALIZED VIEW workspace.default.mv_products_by_level
  SCHEDULE EVERY 1 DAY
AS
  SELECT
    level,
    COUNT(*) AS qty_products,
    AVG(base_price) AS avg_price
  FROM workspace.default.tb_products
  WHERE __END_AT IS NULL
  GROUP BY level;

SELECT * FROM workspace.default.mv_products_by_level
ORDER BY level;
