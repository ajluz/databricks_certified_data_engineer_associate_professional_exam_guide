CREATE TEMPORARY VIEW vw_gold_products_members
	AS
	  SELECT m.*
	  FROM STREAM(tb_products) AS p
	  CROSS JOIN (
	    SELECT * FROM VALUES
	      ('-1', 'Unknown', 'Unknown', CAST(NULL AS DECIMAL(10, 2)),
	          TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31 23:59:59.999999'),
	      ('-2', 'Not applicable', 'Not applicable', CAST(NULL AS DECIMAL(10, 2)),
	          TIMESTAMP'1900-01-01', TIMESTAMP'9999-12-31 23:59:59.999999')
	      AS t(product_uuid, product_name, level, base_price, SysStartTime, SysEndTime)
	  ) AS m;

CREATE OR REFRESH STREAMING TABLE tb_gold_products
	TBLPROPERTIES ("quality" = "gold");

CREATE FLOW tb_gold_products_members_flow
	AS AUTO CDC ONCE INTO tb_gold_products
	  FROM STREAM(vw_gold_products_members)
	  KEYS (product_uuid)
	  SEQUENCE BY SysStartTime
	  STORED AS SCD TYPE 2;

CREATE FLOW tb_gold_products_flow
	AS AUTO CDC INTO tb_gold_products
	  FROM STREAM(tb_products)
	  KEYS (product_uuid)
	  SEQUENCE BY SysStartTime
	  COLUMNS * EXCEPT (__START_AT, __END_AT)
	  STORED AS SCD TYPE 2;