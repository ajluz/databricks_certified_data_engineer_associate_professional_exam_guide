CREATE OR REFRESH STREAMING TABLE workspace.silver.sales_tb
  TBLPROPERTIES ("quality" = "silver");

CREATE FLOW sales_tb_api_flow
  AS INSERT INTO workspace.silver.sales_tb BY NAME
    SELECT * FROM STREAM(vw_sales_api);

CREATE FLOW sales_tb_file_flow
  AS INSERT INTO workspace.silver.sales_tb BY NAME
    SELECT * FROM STREAM(vw_sales_file);
