-- ============================================================================
-- KP CRM Sync V3 - RUST-REPORT-03 Permisos Acotados y Rollback (Laboratorio)
-- ============================================================================

CREATE USER IF NOT EXISTS 'kp_sync_reports_v16'@'%' IDENTIFIED BY 'reports_v16_secret_pass';
GRANT SELECT ON `kp_crm_replica_v16_test`.* TO 'kp_sync_reports_v16'@'%';
GRANT SELECT, UPDATE ON `kp_control_v16_test`.* TO 'kp_sync_reports_v16'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE TEMPORARY TABLES, LOCK TABLES, EXECUTE ON `kp_reportes_v16_test`.* TO 'kp_sync_reports_v16'@'%';
GRANT ALL PRIVILEGES ON `kp_reportes_v16_test`.* TO 'kp_sync_target'@'%';
GRANT SELECT ON `kp_gold`.* TO 'kp_sync_reports_v16'@'%';
GRANT ALL PRIVILEGES ON `kp_gold`.* TO 'kp_sync_target'@'%';
FLUSH PRIVILEGES;

-- Para rollback completo del laboratorio de reportes v16:
-- DROP PROCEDURE IF EXISTS `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor_incremental`;
-- DROP PROCEDURE IF EXISTS `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor`;
-- DROP DATABASE IF EXISTS `kp_reportes_v16_test`;
-- DROP USER IF EXISTS 'kp_sync_reports_v16'@'%';
