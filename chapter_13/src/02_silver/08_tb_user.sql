-- Silver layer: users from two sources, API and FILE.
-- Each source feeds the table through its own append flow, without UNION.
-- The logic of each flow lives in its view: vw_silver_tb_user_api and vw_silver_tb_user_files.
-- user_uuid is unique today in both sources; the uniqueness is checked after each load.
-- check_user_gender only measures: the ON VIOLATION DROP ROW is left commented out to show the
--   change. The views write the gender as NULL when it is not M or F, and the rule counts these
--   rows as failures without dropping them: normalizing one attribute is different from
--   rejecting the whole record;
-- check_user_email only measures.

CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_user (
  CONSTRAINT check_user_gender EXPECT (user_gender IS NOT NULL AND user_gender IN ('M', 'F')), -- ON VIOLATION DROP ROW
  CONSTRAINT check_user_email  EXPECT (user_email IS NOT NULL AND user_email LIKE '%@%'),
  CONSTRAINT check_user_uuid   EXPECT (user_uuid IS NOT NULL)
)
COMMENT 'Website users (API) and employees of the partner companies (FILE).'
TBLPROPERTIES ("quality" = "silver");

CREATE FLOW silver_tb_user_api_flow AS
INSERT INTO workspace.silver.tb_user BY NAME
SELECT * FROM STREAM(vw_silver_tb_user_api);

CREATE FLOW silver_tb_user_files_flow AS
INSERT INTO workspace.silver.tb_user BY NAME
SELECT * FROM STREAM(vw_silver_tb_user_files);
