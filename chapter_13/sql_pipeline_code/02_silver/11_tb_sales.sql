CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_sales (
  CONSTRAINT check_sale_uuid   EXPECT (sale_uuid IS NOT NULL),
  CONSTRAINT check_user_uuid   EXPECT (user_uuid IS NOT NULL),
  CONSTRAINT check_course_name EXPECT (course_name IS NOT NULL),
  CONSTRAINT check_sale_date   EXPECT (sale_date IS NOT NULL),
  CONSTRAINT check_amount_paid EXPECT (amount_paid IS NOT NULL AND amount_paid > 0)
)
COMMENT 'Website sales (API) and corporate purchases of the partner companies (FILE).'
TBLPROPERTIES ("quality" = "silver");

-- One append flow per source writes into the same table, instead of a UNION.
CREATE FLOW silver_tb_sales_api_flow AS
INSERT INTO workspace.silver.tb_sales BY NAME
SELECT * FROM STREAM(vw_silver_tb_sales_api);

CREATE FLOW silver_tb_sales_files_flow AS
INSERT INTO workspace.silver.tb_sales BY NAME
SELECT * FROM STREAM(vw_silver_tb_sales_files);
