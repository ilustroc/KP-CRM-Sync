-- Grants para usuario kp_sync_target sobre réplica, réplica sombra, control y reportes
GRANT ALL PRIVILEGES ON `kp_crm_replica`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_crm_replica_v3_test`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_control`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_control_v3_test`.* TO 'kp_sync_target'@'%';
GRANT ALL PRIVILEGES ON `kp_reportes`.* TO 'kp_sync_target'@'%';
FLUSH PRIVILEGES;
