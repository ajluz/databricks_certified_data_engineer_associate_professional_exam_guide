CREATE OR REFRESH STREAMING TABLE workspace.silver.access_tb (
  CONSTRAINT valid_ip_address
    EXPECT (ip_address != '999.999.999.999') ON VIOLATION DROP ROW,
  CONSTRAINT known_access_location
    EXPECT (access_location != 'unknown')
)
TBLPROPERTIES ("quality" = "silver")
AS
  SELECT
    CAST(access_date AS TIMESTAMP) AS access_timestamp,
    ip_address,
    CASE
      WHEN access_point IN ('iphone', 'android') THEN 'Mobile'
      WHEN access_point IN ('chrome', 'safari', 'firefox') THEN 'Desktop'
      ELSE 'unknown'
    END AS access_location,
    md5(concat(
      CAST(access_date AS TIMESTAMP),
      ip_address,
      CASE
        WHEN access_point IN ('iphone', 'android') THEN 'Mobile'
        WHEN access_point IN ('chrome', 'safari', 'firefox') THEN 'Desktop'
        ELSE 'unknown'
      END
    )) AS access_uuid,
    md5(concat(
      CAST(access_date AS TIMESTAMP),
      payload.user_info.name
    )) AS user_uuid,
    md5(payload.product_info.product_name) AS course_uuid,
    'API' AS source,
    current_timestamp() AS load_date
  FROM STREAM(api_validation)
  WHERE is_quarantined = FALSE;
