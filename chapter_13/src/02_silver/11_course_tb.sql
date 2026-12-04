CREATE OR REFRESH STREAMING TABLE workspace.silver.course_tb
  TBLPROPERTIES ("quality" = "silver");

CREATE FLOW course_tb_flow
  AS AUTO CDC INTO workspace.silver.course_tb
  FROM STREAM(vw_course_data)
  KEYS (course_uuid)
  APPLY AS DELETE WHEN change_type = 'delete'
  SEQUENCE BY change_timestamp
  COLUMNS * EXCEPT (change_type, change_timestamp)
  STORED AS SCD TYPE 1;
