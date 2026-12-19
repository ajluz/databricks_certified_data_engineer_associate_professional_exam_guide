CREATE TEMPORARY VIEW vw_silver_tb_user_files
COMMENT 'Users from the corporate purchases, in the format of tb_user.'
AS
SELECT
  -- A corporate user is identified by the company and the employee name.
  md5(concat_ws('||', coalesce(company_name, ''), coalesce(employee_name, ''))) AS user_uuid,
  employee_name                                AS user_name,
  employee_email                               AS user_email,
  try_cast(age AS INT)                         AS user_age,
  CASE WHEN gender IN ('M', 'F') THEN gender END AS user_gender,
  country                                      AS user_country,
  profession                                   AS user_profession,
  company_name                                 AS user_company,
  'FILE'                                       AS source,
  current_timestamp()                          AS load_date
FROM STREAM(vw_bronze_file_data);
