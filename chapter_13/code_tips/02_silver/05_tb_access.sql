CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_access (
  -- DROP ROW: the access is discarded, and the user and sale views drop the rest of the event.
  CONSTRAINT check_access_ip_address EXPECT (
    ip_address IS NULL 
      OR ip_address != '999.999.999.999'
  ) ON VIOLATION DROP ROW,
  CONSTRAINT check_access_location EXPECT (access_location != 'Unidentified'),
  CONSTRAINT check_access_timestamp EXPECT (access_timestamp IS NOT NULL),
  CONSTRAINT check_access_id EXPECT (access_id IS NOT NULL)
)
COMMENT 'Website accesses from the API: one record per valid access, with its location and the keys of the access, the user, and the course name.'
TBLPROPERTIES ("quality" = "silver")
AS
  SELECT
    access_id,
    try_to_timestamp(access_date) AS access_timestamp,
    ip_address,
    CASE WHEN lower(access_point) IN ('iphone', 'android') THEN 'Mobile'
        WHEN lower(access_point) IN ('chrome', 'safari', 'firefox') THEN 'Desktop'
        ELSE 'Unidentified'
    END AS access_location,
    CASE WHEN payload.user_info.name IS NOT NULL
        THEN md5(concat_ws('||', coalesce(cast(try_to_timestamp(access_date) AS STRING), ''), payload.user_info.name))
    END AS user_uuid,
    payload.product_info.product_name AS course_name,
    'API' AS source,
    current_timestamp() AS load_date
  FROM STREAM(workspace.silver.temp_tb_api_validation)
  WHERE NOT is_invalid_record
    AND (payload.user_info.name IS NULL OR payload.user_info.gender IN ('M', 'F'));  -- same rule as check_user_gender
