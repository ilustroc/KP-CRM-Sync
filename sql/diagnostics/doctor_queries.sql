-- ============================================================================
-- Consultas de solo lectura para el modo Diagnóstico (kp-crm-sync doctor)
-- ============================================================================

-- 1. Verificación de versiones y variables de conexión
SELECT VERSION() AS db_version, @@character_set_database AS charset_db, @@collation_database AS collation_db;

-- 2. Permisos del usuario actual
SHOW GRANTS;

-- 3. Existencia de tablas críticas en la réplica (kp_crm_replica)
SELECT TABLE_NAME, TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = 'kp_crm_replica'
ORDER BY TABLE_NAME;

-- 4. Estado de CDC en origen (u480021566_kpinvest_bd)
SELECT tabla, accion, COUNT(*) AS pendientes
FROM crm_sync_dirty
GROUP BY tabla, accion;

-- 5. Estado de auditoría y última sincronización (kp_control)
SELECT run_id, modo, estado, is_dry_run, started_at_utc, finished_at_utc, duracion_ms,
       cambios_leidos, cambios_insert, cambios_update, cambios_delete
FROM kp_control.crm_sync_runs
ORDER BY started_at_utc DESC
LIMIT 5;

-- 6. Reportes pendientes (kp_control)
SELECT reporte_codigo, periodo, estado, COUNT(*) AS total
FROM kp_control.crm_sync_reportes_pendientes
GROUP BY reporte_codigo, periodo, estado;

-- 7. Reporte de asignaciones (kp_reportes)
SELECT COUNT(*) AS total_asignaciones,
       SUM(CASE WHEN NUEVO_GESTOR IS NOT NULL THEN 1 ELSE 0 END) AS con_nuevo_gestor,
       SUM(CASE WHEN GESTOR_ASIGNADO IS NOT NULL THEN 1 ELSE 0 END) AS con_gestor_asignado,
       SUM(CASE WHEN es_ambiguo = 1 THEN 1 ELSE 0 END) AS ambiguos
FROM kp_reportes.asignaciones
WHERE periodo = 202611;
