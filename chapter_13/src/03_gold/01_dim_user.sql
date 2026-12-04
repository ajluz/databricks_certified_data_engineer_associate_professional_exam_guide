CREATE OR REFRESH MATERIALIZED VIEW workspace.gold.dim_user
  TBLPROPERTIES ("quality" = "gold")
  AS
    SELECT
      * EXCEPT (load_date),
      current_timestamp() AS load_date
    FROM workspace.silver.user_tb;
