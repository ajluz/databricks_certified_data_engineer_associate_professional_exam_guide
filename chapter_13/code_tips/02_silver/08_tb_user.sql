CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_user (
  -- DROP ROW: the user is discarded, and tb_access and the sales views drop the rest of the event.
  CONSTRAINT check_user_gender EXPECT (
    user_gender IS NOT NULL 
      AND user_gender IN ('M', 'F')
  ) ON VIOLATION DROP ROW,
  CONSTRAINT check_user_email  EXPECT (user_email IS NOT NULL AND user_email LIKE '%@%'),
  CONSTRAINT check_user_uuid   EXPECT (user_uuid IS NOT NULL)
)
COMMENT 'Website users (API) and employees of the partner companies (FILE).'
TBLPROPERTIES ("quality" = "silver");

-- One append flow per source writes into the same table, instead of a UNION.
CREATE FLOW silver_tb_user_api_flow AS
INSERT INTO workspace.silver.tb_user BY NAME
SELECT * FROM STREAM(vw_silver_tb_user_api);

CREATE FLOW silver_tb_user_files_flow AS
INSERT INTO workspace.silver.tb_user BY NAME
SELECT * FROM STREAM(vw_silver_tb_user_files);
