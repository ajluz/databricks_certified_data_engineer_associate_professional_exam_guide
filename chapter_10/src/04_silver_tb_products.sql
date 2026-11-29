CREATE OR REFRESH STREAMING TABLE tb_silver_products
	TBLPROPERTIES ("quality" = "silver");

CREATE FLOW tb_silver_products_flow
	AS AUTO CDC INTO tb_silver_products
	  FROM STREAM(tb_products)
	  KEYS (product_uuid)
	  APPLY AS DELETE WHEN __END_AT IS NOT NULL AND __END_AT.SysStartTime IS NULL
	  SEQUENCE BY SysStartTime
	  COLUMNS * EXCEPT (__START_AT, __END_AT)
	  STORED AS SCD TYPE 1;