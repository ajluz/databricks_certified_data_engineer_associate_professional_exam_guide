-- Gold layer: course dimension (dim_course). SCD Type 2.
-- Grain: one version of a course, plus the default members, from vw_gold_dim_course_members.
-- __START_AT and __END_AT hold the change_timestamp of the event that opened and of the event that
-- closed the version. The current version is the row with __END_AT IS NULL.
-- Same key, order, and delete condition as silver.tb_course: the current version of each course
-- is always equal to the silver row.
-- An update closes the open version and opens another; a delete closes the open version and does
-- not remove any row, so the sales of a deleted course keep their version.
-- No TRACK HISTORY: sk_course and load_date change with every event, and tracking only the
-- attributes would overwrite the key of the current version.
-- Facts resolve sk_course through the version of the course valid at the date of the fact
-- ([__START_AT, start of the next version)); without a match, they use -1.

CREATE OR REFRESH STREAMING TABLE workspace.gold.dim_course
COMMENT 'Course dimension with history (SCD Type 2): one row per version of each course, with a surrogate key per version, validity in __START_AT and __END_AT, and the members Unknown (-1) and Not applicable (-2).'
TBLPROPERTIES ("quality" = "gold");

-- Versions of the courses, from the change feed.
CREATE FLOW gold_dim_course_flow AS AUTO CDC INTO workspace.gold.dim_course
FROM STREAM(vw_gold_dim_course_course_data)
KEYS (course_uuid)
APPLY AS DELETE WHEN change_type = 'delete'
SEQUENCE BY change_timestamp
COLUMNS * EXCEPT (change_type, change_timestamp)
STORED AS SCD TYPE 2;

-- Default members, only once (ONCE): the flow reads the view once and stays idle, so the members
-- are never sent again, not even when catalog changes arrive. Same clauses as the flow of the
-- versions.
CREATE FLOW gold_dim_course_members_flow AS AUTO CDC ONCE INTO workspace.gold.dim_course
FROM STREAM(vw_gold_dim_course_members)
KEYS (course_uuid)
APPLY AS DELETE WHEN change_type = 'delete'
SEQUENCE BY change_timestamp
COLUMNS * EXCEPT (change_type, change_timestamp)
STORED AS SCD TYPE 2;
