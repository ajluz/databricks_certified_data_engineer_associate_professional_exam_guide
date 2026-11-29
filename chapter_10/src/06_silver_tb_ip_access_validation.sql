CREATE OR REFRESH STREAMING TABLE tb_ip_access_validation (
	  CONSTRAINT valid_ip_address EXPECT (ip_address != '999.999.999.999')
	)
	TBLPROPERTIES ("quality" = "silver")
	AS
	  SELECT
	    *,
	    CASE
	      WHEN ip_address = '999.999.999.999' THEN TRUE
	      ELSE FALSE
	    END AS is_invalid
	  FROM STREAM(tb_ip_access);