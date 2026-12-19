-- Gold layer: view of the AUTO CDC flow from silver.tb_user to dim_user.
-- sk_user: xxhash64 of user_uuid with the sign bit cleared, a non-negative BIGINT that never
-- changes for the same user. Negative keys are reserved for the default members.
-- load_date: when gold wrote the row.
-- silver_load_date: the silver load time, used only to order the changes.

CREATE TEMPORARY VIEW vw_gold_dim_user_tb_user
COMMENT 'Users of silver.tb_user with the surrogate key computed, in the format of the AUTO CDC flow of dim_user.'
AS
SELECT
  xxhash64(user_uuid) & 9223372036854775807 AS sk_user,
  user_uuid,
  user_name,
  user_email,
  user_age,
  user_gender,
  user_country,
  user_profession,
  user_company,
  source,
  current_timestamp() AS load_date,
  load_date           AS silver_load_date
FROM STREAM(workspace.silver.tb_user);
