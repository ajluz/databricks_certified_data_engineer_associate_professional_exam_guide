CREATE OR REFRESH STREAMING TABLE workspace.gold.dim_course
  TBLPROPERTIES ("quality" = "gold");

CREATE FLOW dim_course_flow
  AS AUTO CDC INTO workspace.gold.dim_course
  FROM STREAM(vw_course_data)
  KEYS (course_uuid)
  APPLY AS DELETE WHEN change_type = 'delete'
  SEQUENCE BY change_timestamp
  COLUMNS * EXCEPT (change_type, change_timestamp, source)
  STORED AS SCD TYPE 2;
