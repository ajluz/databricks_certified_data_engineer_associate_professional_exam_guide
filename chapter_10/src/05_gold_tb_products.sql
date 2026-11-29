CREATE OR REFRESH STREAMING TABLE tb_gold_products
	TBLPROPERTIES ("quality" = "gold");

CREATE FLOW tb_gold_products_flow
	AS AUTO CDC INTO tb_gold_products
	  FROM STREAM(tb_products)
	  KEYS (product_uuid)
	  SEQUENCE BY SysStartTime
	  COLUMNS * EXCEPT (__START_AT, __END_AT)
	  STORED AS SCD TYPE 2;