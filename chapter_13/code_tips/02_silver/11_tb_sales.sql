-- Silver layer: sales from two sources, API and FILE.
-- Each source feeds the table through its own append flow, without UNION.
-- The logic of each flow lives in its view: vw_silver_tb_sales_api and vw_silver_tb_sales_files.
-- No rule drops rows: the five expectations only measure.
-- access_id, payment_method, installments, and installment_amount are NULL in the corporate
-- purchases (FILE), which do not go through the website.
-- The keys of the access and the user use the same expressions as tb_access and tb_user.
-- sale_uuid is unique today in both sources; the uniqueness is checked after each load.

CREATE OR REFRESH STREAMING TABLE workspace.silver.tb_sales (
  CONSTRAINT check_sale_uuid   EXPECT (sale_uuid IS NOT NULL),
  CONSTRAINT check_user_uuid   EXPECT (user_uuid IS NOT NULL),
  CONSTRAINT check_course_name EXPECT (course_name IS NOT NULL),
  CONSTRAINT check_sale_date   EXPECT (sale_date IS NOT NULL),
  CONSTRAINT check_amount_paid EXPECT (amount_paid IS NOT NULL AND amount_paid > 0)
)
COMMENT 'Website sales (API) and corporate purchases of the partner companies (FILE).'
TBLPROPERTIES ("quality" = "silver");

CREATE FLOW silver_tb_sales_api_flow AS
INSERT INTO workspace.silver.tb_sales BY NAME
SELECT * FROM STREAM(vw_silver_tb_sales_api);

CREATE FLOW silver_tb_sales_files_flow AS
INSERT INTO workspace.silver.tb_sales BY NAME
SELECT * FROM STREAM(vw_silver_tb_sales_files);
