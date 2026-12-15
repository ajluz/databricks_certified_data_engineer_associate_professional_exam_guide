-- Gold layer: user dimension (dim_user). Grain: one user. SCD Type 1.
-- Facts resolve sk_user by an inner join on user_uuid. The members are reserved for facts whose
-- user is unknown (-1) or does not exist by nature (-2).
-- Unknown (-1) and Not applicable (-2) mean different things: Unknown is an attribute that applies
-- but whose value is missing or unresolved; Not applicable is an attribute that does not exist
-- for that kind of event.

CREATE OR REFRESH STREAMING TABLE workspace.gold.dim_user
COMMENT 'User dimension: one record per user of silver.tb_user (SCD Type 1), with a stable surrogate key and the members Unknown (-1) and Not applicable (-2).'
TBLPROPERTIES ("quality" = "gold");

-- Users. Silver does not deliver deletions, so there is no delete condition.
CREATE FLOW gold_dim_user_tb_user_flow AS AUTO CDC INTO workspace.gold.dim_user
FROM STREAM(vw_gold_dim_user_tb_user)
KEYS (user_uuid)
SEQUENCE BY silver_load_date
COLUMNS * EXCEPT (silver_load_date)
STORED AS SCD TYPE 1;

-- Default members, loaded only once. A snapshot treats the missing keys as deleted in its version:
-- the 1900 version is older than any silver row, so the users are not deleted. Do not remove
-- WITH VERSION.
CREATE FLOW gold_dim_user_members_flow AS AUTO CDC ONCE INTO workspace.gold.dim_user
FROM SNAPSHOT (
  SELECT CAST(-1 AS BIGINT) AS sk_user, '-1' AS user_uuid,
         'Unknown' AS user_name, 'Unknown' AS user_email,
         CAST(NULL AS INT) AS user_age, 'Unknown' AS user_gender,
         'Unknown' AS user_country, 'Unknown' AS user_profession,
         'Unknown' AS user_company, 'Unknown' AS source,
         current_timestamp() AS load_date
  UNION ALL
  SELECT CAST(-2 AS BIGINT), '-2', 'Not applicable', 'Not applicable', CAST(NULL AS INT),
         'Not applicable', 'Not applicable', 'Not applicable', 'Not applicable',
         'Not applicable', current_timestamp()
)
WITH VERSION (
  SELECT TIMESTAMP'1900-01-01' AS version
  WHERE NOT EXISTS (SELECT 1 FROM last_snapshot_version())
)
KEYS (user_uuid)
STORED AS SCD TYPE 1;
