CREATE OR REFRESH STREAMING TABLE tb_ip_access_clean (
	  CONSTRAINT known_access_point 
      EXPECT (access_point != 'unknown') ON VIOLATION DROP ROW
	)
	TBLPROPERTIES ("quality" = "silver")
	AS
	  SELECT * EXCEPT (is_invalid) 
    FROM STREAM(tb_ip_access_validation)
	  WHERE is_invalid = FALSE;