CREATE OR REFRESH STREAMING TABLE workspace.silver.user_tb (
  CONSTRAINT valid_gender
    EXPECT (user_gender IN ('M', 'F')) ON VIOLATION DROP ROW,
  CONSTRAINT valid_email
    EXPECT (user_email LIKE '%@%')
)
TBLPROPERTIES ("quality" = "silver");

CREATE FLOW user_tb_api_flow
  AS INSERT INTO workspace.silver.user_tb BY NAME
    SELECT
      md5(concat(
        CAST(access_date AS TIMESTAMP),
        payload.user_info.name
      )) AS user_uuid,
      payload.user_info.name AS user_name,
      payload.user_info.email AS user_email,
      CAST(payload.user_info.age AS INT) AS user_age,
      payload.user_info.gender AS user_gender,
      payload.user_info.state AS user_state,
      payload.user_info.profession AS user_profession,
      CAST(NULL AS STRING) AS user_company,
      'API' AS source,
      current_timestamp() AS load_date
    FROM STREAM(api_validation)
    WHERE payload.user_info IS NOT NULL
      AND is_quarantined = FALSE;

CREATE FLOW user_tb_file_flow
  AS INSERT INTO workspace.silver.user_tb BY NAME
    SELECT
      md5(concat(company_name, employee_name)) AS user_uuid,
      employee_name AS user_name,
      employee_email AS user_email,
      CAST(age AS INT) AS user_age,
      gender AS user_gender,
      state AS user_state,
      profession AS user_profession,
      company_name AS user_company,
      'FILE' AS source,
      current_timestamp() AS load_date
    FROM STREAM(vw_file_data);
