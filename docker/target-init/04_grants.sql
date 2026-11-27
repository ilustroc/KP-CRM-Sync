-- Grants para usuario kp_sync_target sobre réplica, réplica sombra, control y reportes
GRANT ALL PRIVILEGES ON `kp_crm_replica`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_crm_replica_v3_test`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_control`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_control_v3_test`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_reportes`.* TO 'kp_sync_target'@'%';

-- Usuario de prueba para verificar aislamiento de permisos en tests de integración Docker
CREATE USER IF NOT EXISTS 'kp_sync_pilot'@'%' IDENTIFIED BY 'pilot_secret_pass';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_crm_replica_v3_test`.* TO 'kp_sync_pilot'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_control_v3_test`.* TO 'kp_sync_pilot'@'%';

FLUSH PRIVILEGES;
