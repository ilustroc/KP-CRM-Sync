-- ============================================================================
-- KP CRM Sync V3 - RUST-16 Privilegios mínimos para piloto candidato (16 tablas)
--
-- INSTRUCCIONES PARA EL ADMINISTRADOR DEL VPS:
-- 1. Generar contraseña segura: openssl rand -base64 32
-- 2. Reemplazar '<PASSWORD_PILOTO_V16_SEGURO>' por el valor generado.
-- 3. Restringir a 127.0.0.1 y localhost (no usar @'%').
-- 4. Sin permisos sobre kp_crm_replica, kp_control, kp_reportes ni kp_crm_replica_v3_test.
-- ============================================================================

CREATE USER IF NOT EXISTS 'kp_sync_pilot_v16'@'127.0.0.1' IDENTIFIED BY '<PASSWORD_PILOTO_V16_SEGURO>';
CREATE USER IF NOT EXISTS 'kp_sync_pilot_v16'@'localhost' IDENTIFIED BY '<PASSWORD_PILOTO_V16_SEGURO>';

GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_crm_replica_v16_test`.* TO 'kp_sync_pilot_v16'@'127.0.0.1';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_control_v16_test`.* TO 'kp_sync_pilot_v16'@'127.0.0.1';

GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_crm_replica_v16_test`.* TO 'kp_sync_pilot_v16'@'localhost';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_control_v16_test`.* TO 'kp_sync_pilot_v16'@'localhost';

FLUSH PRIVILEGES;
