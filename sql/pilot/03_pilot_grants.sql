-- ============================================================================
-- KP CRM Sync V3 - Privilegios acotados para usuario del piloto en MySQL VPS
-- Otorga permisos estrictamente sobre kp_crm_replica_v3_test y kp_control_v3_test
-- NUNCA otorga acceso a kp_crm_replica, kp_control ni kp_reportes productivos
-- ============================================================================

CREATE USER IF NOT EXISTS 'kp_sync_pilot'@'%' IDENTIFIED BY 'pilot_secret_pass';

GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_crm_replica_v3_test`.* TO 'kp_sync_pilot'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_control_v3_test`.* TO 'kp_sync_pilot'@'%';

FLUSH PRIVILEGES;
