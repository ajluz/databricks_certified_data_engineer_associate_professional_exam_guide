SELECT :table_name AS table_name, COUNT(*) AS qty_rows
FROM IDENTIFIER('workspace.default.' || :table_name);
