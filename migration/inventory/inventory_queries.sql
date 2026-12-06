/* Run against the legacy Synapse dedicated pool to build / refresh object_inventory.csv */

-- 1. Tables with distribution, rows and size
SELECT  s.name AS schema_name, t.name AS table_name, tdp.distribution_policy_desc,
        SUM(nps.row_count) AS row_count,
        SUM(nps.reserved_page_count) * 8 / 1024 AS reserved_mb
FROM    sys.tables t
JOIN    sys.schemas s ON s.schema_id = t.schema_id
JOIN    sys.pdw_table_distribution_properties tdp ON tdp.object_id = t.object_id
JOIN    sys.pdw_table_mappings tm ON tm.object_id = t.object_id
JOIN    sys.pdw_nodes_tables nt ON nt.name = tm.physical_name
JOIN    sys.dm_pdw_nodes_db_partition_stats nps
        ON nps.object_id = nt.object_id AND nps.pdw_node_id = nt.pdw_node_id AND nps.index_id IN (0, 1)
GROUP BY s.name, t.name, tdp.distribution_policy_desc
ORDER BY row_count DESC;

-- 2. Procedures and views with size of definition (rough complexity signal)
SELECT  s.name AS schema_name, o.name, o.type_desc, LEN(m.definition) AS definition_chars,
        CASE WHEN m.definition LIKE '%CURSOR%' OR m.definition LIKE '%WHILE%' THEN 1 ELSE 0 END AS has_loops,
        CASE WHEN m.definition LIKE '%EXEC(%' OR m.definition LIKE '%sp_executesql%' THEN 1 ELSE 0 END AS has_dynamic_sql
FROM    sys.objects o
JOIN    sys.schemas s ON s.schema_id = o.schema_id
JOIN    sys.sql_modules m ON m.object_id = o.object_id
WHERE   o.type IN ('P', 'V', 'FN', 'TF', 'IF')
ORDER BY definition_chars DESC;

-- 3. Dependencies (what reads/writes what) - drives wave planning
SELECT  OBJECT_SCHEMA_NAME(d.referencing_id) + '.' + OBJECT_NAME(d.referencing_id) AS referencing_object,
        d.referenced_schema_name + '.' + d.referenced_entity_name                 AS referenced_object
FROM    sys.sql_expression_dependencies d
ORDER BY 1, 2;

-- 4. Who actually queries the pool (last 30 days of requests retained) - find report consumers
SELECT  TOP 200 r.submit_time, s.login_name, s.app_name, LEFT(r.command, 200) AS command
FROM    sys.dm_pdw_exec_requests r
JOIN    sys.dm_pdw_exec_sessions s ON s.session_id = r.session_id
WHERE   r.status = 'Completed' AND s.login_name NOT LIKE 'svc_etl%'
ORDER BY r.submit_time DESC;
