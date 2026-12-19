CREATE TEMPORARY VIEW vw_gold_dim_user_tb_user
COMMENT 'Users of silver.tb_user with the surrogate key computed, in the format of the AUTO CDC flow of dim_user.'
AS
SELECT
  -- Surrogate key: hash of the natural key with the sign bit cleared; negative keys are the members.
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
  -- Orders the changes of the same user (SEQUENCE BY).
  load_date           AS silver_load_date
FROM STREAM(workspace.silver.tb_user);
