-- ============================================================================
-- KP CRM Sync V3 - Privilegios acotados para usuario del piloto en MySQL VPS
--
-- INSTRUCCIONES DE SEGURIDAD PARA EL ADMINISTRADOR DEL VPS:
-- 1. Generar una contraseña criptográficamente segura de 32 bytes (base64):
--    openssl rand -base64 32
-- 2. Reemplazar '<PASSWORD_SEGURO_GENERADO>' con el hash/password generado.
-- 3. Restringir la conexión exclusivamente a 127.0.0.1 y localhost (nunca utilizar @'%').
-- 4. Almacenar la credencial en el VPS utilizando systemd LoadCredential o archivo con chmod 600.
-- ============================================================================

CREATE USER IF NOT EXISTS 'kp_sync_pilot'@'127.0.0.1' IDENTIFIED BY '<PASSWORD_SEGURO_GENERADO>';
CREATE USER IF NOT EXISTS 'kp_sync_pilot'@'localhost' IDENTIFIED BY '<PASSWORD_SEGURO_GENERADO>';

GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_crm_replica_v3_test`.* TO 'kp_sync_pilot'@'127.0.0.1';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_control_v3_test`.* TO 'kp_sync_pilot'@'127.0.0.1';

GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_crm_replica_v3_test`.* TO 'kp_sync_pilot'@'localhost';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `kp_control_v3_test`.* TO 'kp_sync_pilot'@'localhost';

FLUSH PRIVILEGES;
