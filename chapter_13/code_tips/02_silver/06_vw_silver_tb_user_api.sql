-- Silver layer: view of the flow from the API source to tb_user.
-- Reads the valid events of temp_tb_api_validation that carry a user and delivers exactly the
-- columns of tb_user. user_uuid uses the same expression as tb_access.
-- An event whose access tb_access drops (IP 999.999.999.999, check_access_ip_address) is left out
-- with the same condition: the event leaves the silver layer as a whole, so no user remains without
-- its access.
-- user_gender: NULL when the gender is not M or F. This normalization keeps the user and
-- discards only the invalid attribute; check_user_gender counts these rows.

CREATE TEMPORARY VIEW vw_silver_tb_user_api
COMMENT 'Users from the valid API events, in the format of tb_user.'
AS
SELECT
  md5(concat_ws('||', coalesce(cast(try_to_timestamp(access_date) AS STRING), ''), payload.user_info.name)) AS user_uuid,
  payload.user_info.name                       AS user_name,
  payload.user_info.email                      AS user_email,
  try_cast(payload.user_info.age AS INT)       AS user_age,
  CASE WHEN payload.user_info.gender IN ('M', 'F') THEN payload.user_info.gender END AS user_gender,
  payload.user_info.country                    AS user_country,
  payload.user_info.profession                 AS user_profession,
  CAST(NULL AS STRING)                         AS user_company,
  'API'                                        AS source,
  current_timestamp()                          AS load_date
FROM STREAM(workspace.silver.temp_tb_api_validation)
WHERE NOT is_invalid_record
  AND payload.user_info.name IS NOT NULL
  AND (ip_address IS NULL OR ip_address != '999.999.999.999');  -- same rule as check_access_ip_address
