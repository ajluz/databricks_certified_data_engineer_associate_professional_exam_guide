CREATE OR REFRESH PRIVATE STREAMING TABLE tb_ip_access_quarantine (
	  -- Option 1 - merge all expectations to have a single name in the event log
	  CONSTRAINT quarantined_row 
	  	EXPECT (ip_address != '999.999.999.999' AND access_point != 'unknown'),
	  -- Option 2 - keep the expectations separate, with one entry per name
	  CONSTRAINT valid_ip_address 
	  	EXPECT (ip_address != '999.999.999.999'),
	  CONSTRAINT known_access_point 
	  	EXPECT (access_point != 'unknown')
	)
	PARTITIONED BY (is_quarantined)
	AS
	  SELECT
	    *,
	    NOT (
	      (ip_address != '999.999.999.999') 
	      AND (access_point != 'unknown')
	    ) AS is_quarantined
	  FROM STREAM(tb_ip_access);

CREATE TEMPORARY VIEW vw_ip_access_valid
	AS
	  SELECT * FROM tb_ip_access_quarantine
	  WHERE is_quarantined = FALSE;

CREATE TEMPORARY VIEW vw_ip_access_invalid
	AS
	  SELECT * FROM tb_ip_access_quarantine
	  WHERE is_quarantined = TRUE;

CREATE OR REFRESH MATERIALIZED VIEW mv_ip_access_valid
	TBLPROPERTIES ("quality" = "silver")
	AS
	  SELECT * EXCEPT (is_quarantined)
	  FROM vw_ip_access_valid;

CREATE OR REFRESH MATERIALIZED VIEW mv_ip_access_invalid
	TBLPROPERTIES ("quality" = "silver")
	AS
	  SELECT * EXCEPT (is_quarantined)
	  FROM vw_ip_access_invalid;