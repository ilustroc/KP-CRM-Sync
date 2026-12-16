-- ============================================================================
-- KP CRM Sync V3 - RUST-REPORT-03 Permisos Mínimos para Instalación VPS (pilot_v16)
--
-- INSTRUCCIONES PARA EL ADMINISTRADOR DEL VPS:
-- 1. Generar una contraseña aleatoria segura antes de ejecutar:
--      openssl rand -base64 32
-- 2. Reemplazar '<PASSWORD_REPORTES_V16_SEGURO>' por el valor generado
--    (nunca usar contraseñas fijas ni de laboratorio).
-- 3. Restringir estrictamente a '127.0.0.1' y 'localhost' (prohibido comodín remoto '%').
-- 4. Este usuario NO recibe ningún privilegio sobre kp_crm_replica,
--    kp_control, kp_reportes, kp_crm_replica_v3_test ni kp_control_v3_test.
-- ============================================================================

CREATE USER IF NOT EXISTS 'kp_sync_reports_v16'@'127.0.0.1'
    IDENTIFIED BY '<PASSWORD_REPORTES_V16_SEGURO>';
CREATE USER IF NOT EXISTS 'kp_sync_reports_v16'@'localhost'
    IDENTIFIED BY '<PASSWORD_REPORTES_V16_SEGURO>';

-- Lectura estricta de las 3 tablas fuente CRM necesarias en réplica piloto v16
GRANT SELECT ON `kp_crm_replica_v16_test`.`clientes_cuentas` TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT SELECT ON `kp_crm_replica_v16_test`.`asignar_clientes` TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT SELECT ON `kp_crm_replica_v16_test`.`users` TO 'kp_sync_reports_v16'@'127.0.0.1';

GRANT SELECT ON `kp_crm_replica_v16_test`.`clientes_cuentas` TO 'kp_sync_reports_v16'@'localhost';
GRANT SELECT ON `kp_crm_replica_v16_test`.`asignar_clientes` TO 'kp_sync_reports_v16'@'localhost';
GRANT SELECT ON `kp_crm_replica_v16_test`.`users` TO 'kp_sync_reports_v16'@'localhost';

-- Lectura de cambios y gestión acotada de cola y bloqueo exclusivo en control piloto v16
GRANT SELECT ON `kp_control_v16_test`.`crm_sync_cambios` TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT SELECT, UPDATE ON `kp_control_v16_test`.`crm_sync_reportes_pendientes` TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT SELECT, INSERT, UPDATE, DELETE ON `kp_control_v16_test`.`crm_sync_locks` TO 'kp_sync_reports_v16'@'127.0.0.1';

GRANT SELECT ON `kp_control_v16_test`.`crm_sync_cambios` TO 'kp_sync_reports_v16'@'localhost';
GRANT SELECT, UPDATE ON `kp_control_v16_test`.`crm_sync_reportes_pendientes` TO 'kp_sync_reports_v16'@'localhost';
GRANT SELECT, INSERT, UPDATE, DELETE ON `kp_control_v16_test`.`crm_sync_locks` TO 'kp_sync_reports_v16'@'localhost';

-- Lectura dinámica sobre tablas mensuales de exclusiones (asignaciones_excluidas_<YYYYMM>)
-- y escritura estricta únicamente en NUEVO_GESTOR, CANAL, T_CANAL / log dentro de kp_reportes_v16_test
GRANT SELECT ON `kp_reportes_v16_test`.* TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT UPDATE (NUEVO_GESTOR, CANAL, T_CANAL) ON `kp_reportes_v16_test`.`asignaciones` TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT INSERT ON `kp_reportes_v16_test`.`asignaciones_log_gestores` TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT CREATE TEMPORARY TABLES ON `kp_reportes_v16_test`.* TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT EXECUTE ON PROCEDURE `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor_incremental` TO 'kp_sync_reports_v16'@'127.0.0.1';
GRANT EXECUTE ON PROCEDURE `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor` TO 'kp_sync_reports_v16'@'127.0.0.1';

GRANT SELECT ON `kp_reportes_v16_test`.* TO 'kp_sync_reports_v16'@'localhost';
GRANT UPDATE (NUEVO_GESTOR, CANAL, T_CANAL) ON `kp_reportes_v16_test`.`asignaciones` TO 'kp_sync_reports_v16'@'localhost';
GRANT INSERT ON `kp_reportes_v16_test`.`asignaciones_log_gestores` TO 'kp_sync_reports_v16'@'localhost';
GRANT CREATE TEMPORARY TABLES ON `kp_reportes_v16_test`.* TO 'kp_sync_reports_v16'@'localhost';
GRANT EXECUTE ON PROCEDURE `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor_incremental` TO 'kp_sync_reports_v16'@'localhost';
GRANT EXECUTE ON PROCEDURE `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor` TO 'kp_sync_reports_v16'@'localhost';

FLUSH PRIVILEGES;

-- Verificación recomendada tras ejecutar:
-- SELECT user, host FROM mysql.user WHERE user = 'kp_sync_reports_v16';
-- SHOW GRANTS FOR 'kp_sync_reports_v16'@'127.0.0.1';
