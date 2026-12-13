SELECT *
-- FROM workspace.default.mv_access_by_point
FROM workspace.default.mv_access_by_points -- to enforce an error
ORDER BY qty_access DESC;
