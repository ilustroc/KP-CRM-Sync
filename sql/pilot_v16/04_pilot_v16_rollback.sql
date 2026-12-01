-- ============================================================================
-- KP CRM Sync V3 - RUST-16 Rollback limpio del entorno piloto candidato
-- No modifica kp_crm_replica (Python), kp_control, ni el piloto v1/v2 (*_v3_test).
-- ============================================================================

DROP USER IF EXISTS 'kp_sync_pilot_v16'@'127.0.0.1';
DROP USER IF EXISTS 'kp_sync_pilot_v16'@'localhost';
DROP DATABASE IF EXISTS `kp_crm_replica_v16_test`;
DROP DATABASE IF EXISTS `kp_control_v16_test`;
FLUSH PRIVILEGES;
