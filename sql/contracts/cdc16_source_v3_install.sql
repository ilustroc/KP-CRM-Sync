-- ============================================================================
-- KP CRM Sync V3 - CDC-18 Instalacion de Origen MariaDB (Referencia/Lab)
-- Manifest SHA-256: 31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4
-- Nota: En Laravel/Hostinger el instalador canonico es 'php artisan crm:cdc-v3 install'
-- ============================================================================

CREATE TABLE IF NOT EXISTS `crm_sync_dirty_v3` (
    `tabla` VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    `tipo_clave` VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    `fila_id` VARCHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `revision` CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    `fecha_utc` DATETIME(6) NOT NULL,
    PRIMARY KEY (`tabla`, `tipo_clave`, `fila_id`),
    KEY `crm_sync_poll_v3` (`fecha_utc`, `tabla`, `tipo_clave`, `fila_id`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `crm_sync_state_v3` (
    `id` TINYINT UNSIGNED NOT NULL PRIMARY KEY,
    `epoch` CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    `capture_active` TINYINT UNSIGNED NOT NULL,
    `manifest_sha256` CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL
) ENGINE=InnoDB;

INSERT INTO `crm_sync_state_v3` (`id`, `epoch`, `capture_active`, `manifest_sha256`)
VALUES (1, UUID(), 1, '31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4')
ON DUPLICATE KEY UPDATE `capture_active` = 1, `manifest_sha256` = '31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4';

DROP TRIGGER IF EXISTS `crm_cdc_v3_migrations_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_migrations_ai` AFTER INSERT ON `migrations` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'migrations', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_migrations_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_migrations_au` AFTER UPDATE ON `migrations` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'migrations', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`migration` <=> BINARY NEW.`migration`) OR NOT (BINARY OLD.`batch` <=> BINARY NEW.`batch`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'migrations', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_migrations_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_migrations_bd` BEFORE DELETE ON `migrations` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'migrations', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_users_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_users_ai` AFTER INSERT ON `users` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'users', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_users_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_users_au` AFTER UPDATE ON `users` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'users', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`name` <=> BINARY NEW.`name`) OR NOT (BINARY OLD.`email` <=> BINARY NEW.`email`) OR NOT (BINARY OLD.`role` <=> BINARY NEW.`role`) OR NOT (BINARY OLD.`supervisor_id` <=> BINARY NEW.`supervisor_id`) OR NOT (BINARY OLD.`active` <=> BINARY NEW.`active`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'users', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_users_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_users_bd` BEFORE DELETE ON `users` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `asignar_clientes` f0 WHERE f0.`aprobado_por_user_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `asignar_clientes` f0 WHERE f0.`asesor_destino_user_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `asignar_clientes` f0 WHERE f0.`solicitante_user_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_cliente_cuenta', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `ccd_cliente_cuenta` f0 WHERE f0.`confirmado_por_user_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cliente_bloqueos', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `cliente_bloqueos` f0 WHERE f0.`user_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `promesas_pago` f0 WHERE f0.`aprobado_por` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `promesas_pago` f0 WHERE f0.`pre_aprobado_por` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `promesas_pago` f0 WHERE f0.`rechazado_por` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `promesas_pago` f0 WHERE f0.`user_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'users', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_clientes_cuentas_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_clientes_cuentas_ai` AFTER INSERT ON `clientes_cuentas` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'clientes_cuentas', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_clientes_cuentas_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_clientes_cuentas_au` AFTER UPDATE ON `clientes_cuentas` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'clientes_cuentas', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`numdoc` <=> BINARY NEW.`numdoc`) OR NOT (BINARY OLD.`cuenta` <=> BINARY NEW.`cuenta`) OR NOT (BINARY OLD.`nombre` <=> BINARY NEW.`nombre`) OR NOT (BINARY OLD.`dpto` <=> BINARY NEW.`dpto`) OR NOT (BINARY OLD.`operacion` <=> BINARY NEW.`operacion`) OR NOT (BINARY OLD.`entidad` <=> BINARY NEW.`entidad`) OR NOT (BINARY OLD.`producto` <=> BINARY NEW.`producto`) OR NOT (BINARY OLD.`cosecha` <=> BINARY NEW.`cosecha`) OR NOT (BINARY OLD.`moneda` <=> BINARY NEW.`moneda`) OR NOT (BINARY OLD.`fecha_compra` <=> BINARY NEW.`fecha_compra`) OR NOT (BINARY OLD.`fecha_castigo` <=> BINARY NEW.`fecha_castigo`) OR NOT (BINARY OLD.`deuda_capital` <=> BINARY NEW.`deuda_capital`) OR NOT (BINARY OLD.`interes` <=> BINARY NEW.`interes`) OR NOT (BINARY OLD.`deuda_total` <=> BINARY NEW.`deuda_total`) OR NOT (BINARY OLD.`direccion` <=> BINARY NEW.`direccion`) OR NOT (BINARY OLD.`provincia` <=> BINARY NEW.`provincia`) OR NOT (BINARY OLD.`distrito` <=> BINARY NEW.`distrito`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'clientes_cuentas', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_clientes_cuentas_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_clientes_cuentas_bd` BEFORE DELETE ON `clientes_cuentas` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `asignar_clientes` f0 WHERE f0.`cliente_cuenta_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'clientes_cuentas', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_archivos_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_archivos_ai` AFTER INSERT ON `ccd_archivos` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_archivos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_archivos_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_archivos_au` AFTER UPDATE ON `ccd_archivos` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_archivos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`disk` <=> BINARY NEW.`disk`) OR NOT (BINARY OLD.`path` <=> BINARY NEW.`path`) OR NOT (BINARY OLD.`sha256` <=> BINARY NEW.`sha256`) OR NOT (BINARY OLD.`size_bytes` <=> BINARY NEW.`size_bytes`) OR NOT (BINARY OLD.`mime_type` <=> BINARY NEW.`mime_type`) OR NOT (BINARY OLD.`nombre_original` <=> BINARY NEW.`nombre_original`) OR NOT (BINARY OLD.`verified_at` <=> BINARY NEW.`verified_at`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_archivos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_archivos_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_archivos_bd` BEFORE DELETE ON `ccd_archivos` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_archivos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_lotes_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_pagos_lotes_ai` AFTER INSERT ON `pagos_lotes` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos_lotes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_lotes_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_pagos_lotes_au` AFTER UPDATE ON `pagos_lotes` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos_lotes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`archivo` <=> BINARY NEW.`archivo`) OR NOT (BINARY OLD.`usuario_id` <=> BINARY NEW.`usuario_id`) OR NOT (BINARY OLD.`total_registros` <=> BINARY NEW.`total_registros`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos_lotes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_lotes_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_pagos_lotes_bd` BEFORE DELETE ON `pagos_lotes` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `pagos` f0 WHERE f0.`lote_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos_lotes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_association_runs_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_association_runs_ai` AFTER INSERT ON `ccd_association_runs` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_association_runs', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_association_runs_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_association_runs_au` AFTER UPDATE ON `ccd_association_runs` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_association_runs', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`execution_id` <=> BINARY NEW.`execution_id`) OR NOT (BINARY OLD.`mode` <=> BINARY NEW.`mode`) OR NOT (BINARY OLD.`status` <=> BINARY NEW.`status`) OR NOT (BINARY OLD.`filters` <=> BINARY NEW.`filters`) OR NOT (BINARY OLD.`batch_size` <=> BINARY NEW.`batch_size`) OR NOT (BINARY OLD.`last_ccd_id` <=> BINARY NEW.`last_ccd_id`) OR NOT (BINARY OLD.`processed` <=> BINARY NEW.`processed`) OR NOT (BINARY OLD.`eligible` <=> BINARY NEW.`eligible`) OR NOT (BINARY OLD.`confirmed` <=> BINARY NEW.`confirmed`) OR NOT (BINARY OLD.`already_confirmed` <=> BINARY NEW.`already_confirmed`) OR NOT (BINARY OLD.`not_eligible` <=> BINARY NEW.`not_eligible`) OR NOT (BINARY OLD.`reviews` <=> BINARY NEW.`reviews`) OR NOT (BINARY OLD.`conflicts` <=> BINARY NEW.`conflicts`) OR NOT (BINARY OLD.`errors` <=> BINARY NEW.`errors`) OR NOT (BINARY OLD.`elapsed_seconds` <=> BINARY NEW.`elapsed_seconds`) OR NOT (BINARY OLD.`documents_per_second` <=> BINARY NEW.`documents_per_second`) OR NOT (BINARY OLD.`last_query_count` <=> BINARY NEW.`last_query_count`) OR NOT (BINARY OLD.`peak_memory_bytes` <=> BINARY NEW.`peak_memory_bytes`) OR NOT (BINARY OLD.`last_report_path` <=> BINARY NEW.`last_report_path`) OR NOT (BINARY OLD.`stop_reason` <=> BINARY NEW.`stop_reason`) OR NOT (BINARY OLD.`started_at` <=> BINARY NEW.`started_at`) OR NOT (BINARY OLD.`last_heartbeat_at` <=> BINARY NEW.`last_heartbeat_at`) OR NOT (BINARY OLD.`finished_at` <=> BINARY NEW.`finished_at`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_association_runs', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_association_runs_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_association_runs_bd` BEFORE DELETE ON `ccd_association_runs` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_association_runs', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_asignar_clientes_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_asignar_clientes_ai` AFTER INSERT ON `asignar_clientes` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_asignar_clientes_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_asignar_clientes_au` AFTER UPDATE ON `asignar_clientes` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`numdoc` <=> BINARY NEW.`numdoc`) OR NOT (BINARY OLD.`operacion` <=> BINARY NEW.`operacion`) OR NOT (BINARY OLD.`cliente_cuenta_id` <=> BINARY NEW.`cliente_cuenta_id`) OR NOT (BINARY OLD.`name` <=> BINARY NEW.`name`) OR NOT (BINARY OLD.`solicitante_user_id` <=> BINARY NEW.`solicitante_user_id`) OR NOT (BINARY OLD.`asesor_destino_user_id` <=> BINARY NEW.`asesor_destino_user_id`) OR NOT (BINARY OLD.`fecha_solicitud` <=> BINARY NEW.`fecha_solicitud`) OR NOT (BINARY OLD.`motivo` <=> BINARY NEW.`motivo`) OR NOT (BINARY OLD.`estado` <=> BINARY NEW.`estado`) OR NOT (BINARY OLD.`aprobado_por_user_id` <=> BINARY NEW.`aprobado_por_user_id`) OR NOT (BINARY OLD.`fecha_aprobacion` <=> BINARY NEW.`fecha_aprobacion`) OR NOT (BINARY OLD.`observacion_resolucion` <=> BINARY NEW.`observacion_resolucion`) OR NOT (BINARY OLD.`origen` <=> BINARY NEW.`origen`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_asignar_clientes_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_asignar_clientes_bd` BEFORE DELETE ON `asignar_clientes` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cliente_bloqueos_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cliente_bloqueos_ai` AFTER INSERT ON `cliente_bloqueos` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cliente_bloqueos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cliente_bloqueos_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cliente_bloqueos_au` AFTER UPDATE ON `cliente_bloqueos` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cliente_bloqueos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`user_id` <=> BINARY NEW.`user_id`) OR NOT (BINARY OLD.`numdoc` <=> BINARY NEW.`numdoc`) OR NOT (BINARY OLD.`motivo` <=> BINARY NEW.`motivo`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cliente_bloqueos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cliente_bloqueos_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cliente_bloqueos_bd` BEFORE DELETE ON `cliente_bloqueos` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cliente_bloqueos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cna_solicitudes_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cna_solicitudes_ai` AFTER INSERT ON `cna_solicitudes` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cna_solicitudes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cna_solicitudes_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cna_solicitudes_au` AFTER UPDATE ON `cna_solicitudes` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cna_solicitudes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`correlativo` <=> BINARY NEW.`correlativo`) OR NOT (BINARY OLD.`nro_carta` <=> BINARY NEW.`nro_carta`) OR NOT (BINARY OLD.`fecha_pago_realizado` <=> BINARY NEW.`fecha_pago_realizado`) OR NOT (BINARY OLD.`monto_pagado` <=> BINARY NEW.`monto_pagado`) OR NOT (BINARY OLD.`observacion` <=> BINARY NEW.`observacion`) OR NOT (BINARY OLD.`numdoc` <=> BINARY NEW.`numdoc`) OR NOT (BINARY OLD.`titular` <=> BINARY NEW.`titular`) OR NOT (BINARY OLD.`producto` <=> BINARY NEW.`producto`) OR NOT (BINARY OLD.`operaciones` <=> BINARY NEW.`operaciones`) OR NOT (BINARY OLD.`nota` <=> BINARY NEW.`nota`) OR NOT (BINARY OLD.`workflow_estado` <=> BINARY NEW.`workflow_estado`) OR NOT (BINARY OLD.`user_id` <=> BINARY NEW.`user_id`) OR NOT (BINARY OLD.`pre_aprobado_por` <=> BINARY NEW.`pre_aprobado_por`) OR NOT (BINARY OLD.`pre_aprobado_at` <=> BINARY NEW.`pre_aprobado_at`) OR NOT (BINARY OLD.`aprobado_por` <=> BINARY NEW.`aprobado_por`) OR NOT (BINARY OLD.`aprobado_at` <=> BINARY NEW.`aprobado_at`) OR NOT (BINARY OLD.`rechazado_por` <=> BINARY NEW.`rechazado_por`) OR NOT (BINARY OLD.`rechazado_at` <=> BINARY NEW.`rechazado_at`) OR NOT (BINARY OLD.`motivo_rechazo` <=> BINARY NEW.`motivo_rechazo`) OR NOT (BINARY OLD.`docx_path` <=> BINARY NEW.`docx_path`) OR NOT (BINARY OLD.`pdf_path` <=> BINARY NEW.`pdf_path`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cna_solicitudes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cna_solicitudes_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cna_solicitudes_bd` BEFORE DELETE ON `cna_solicitudes` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cna_solicitudes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_clientes_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_clientes_ai` AFTER INSERT ON `ccd_clientes` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_clientes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_clientes_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_clientes_au` AFTER UPDATE ON `ccd_clientes` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_clientes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`numdoc` <=> BINARY NEW.`numdoc`) OR NOT (BINARY OLD.`pdf` <=> BINARY NEW.`pdf`) OR NOT (BINARY OLD.`cosecha` <=> BINARY NEW.`cosecha`) OR NOT (BINARY OLD.`link` <=> BINARY NEW.`link`) OR NOT (BINARY OLD.`ccd_archivo_id` <=> BINARY NEW.`ccd_archivo_id`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_clientes', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_clientes_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_clientes_bd` BEFORE DELETE ON `ccd_clientes` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_clientes', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_pagos_ai` AFTER INSERT ON `pagos` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_pagos_au` AFTER UPDATE ON `pagos` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`lote_id` <=> BINARY NEW.`lote_id`) OR NOT (BINARY OLD.`numdoc` <=> BINARY NEW.`numdoc`) OR NOT (BINARY OLD.`operacion` <=> BINARY NEW.`operacion`) OR NOT (BINARY OLD.`entidad` <=> BINARY NEW.`entidad`) OR NOT (BINARY OLD.`nombre_cliente` <=> BINARY NEW.`nombre_cliente`) OR NOT (BINARY OLD.`monto_pagado` <=> BINARY NEW.`monto_pagado`) OR NOT (BINARY OLD.`fecha` <=> BINARY NEW.`fecha`) OR NOT (BINARY OLD.`gestor` <=> BINARY NEW.`gestor`) OR NOT (BINARY OLD.`cosecha` <=> BINARY NEW.`cosecha`) OR NOT (BINARY OLD.`cuenta_recaudo` <=> BINARY NEW.`cuenta_recaudo`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_pagos_bd` BEFORE DELETE ON `pagos` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'pagos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesas_pago_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesas_pago_ai` AFTER INSERT ON `promesas_pago` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesas_pago_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesas_pago_au` AFTER UPDATE ON `promesas_pago` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`numdoc` <=> BINARY NEW.`numdoc`) OR NOT (BINARY OLD.`telefono` <=> BINARY NEW.`telefono`) OR NOT (BINARY OLD.`operacion` <=> BINARY NEW.`operacion`) OR NOT (BINARY OLD.`fecha_promesa` <=> BINARY NEW.`fecha_promesa`) OR NOT (BINARY OLD.`fecha_pago` <=> BINARY NEW.`fecha_pago`) OR NOT (BINARY OLD.`monto` <=> BINARY NEW.`monto`) OR NOT (BINARY OLD.`workflow_estado` <=> BINARY NEW.`workflow_estado`) OR NOT (BINARY OLD.`tipo` <=> BINARY NEW.`tipo`) OR NOT (BINARY OLD.`nro_cuotas` <=> BINARY NEW.`nro_cuotas`) OR NOT (BINARY OLD.`monto_convenio` <=> BINARY NEW.`monto_convenio`) OR NOT (BINARY OLD.`monto_cuota` <=> BINARY NEW.`monto_cuota`) OR NOT (BINARY OLD.`cuota_dia` <=> BINARY NEW.`cuota_dia`) OR NOT (BINARY OLD.`estado` <=> BINARY NEW.`estado`) OR NOT (BINARY OLD.`nota` <=> BINARY NEW.`nota`) OR NOT (BINARY OLD.`user_id` <=> BINARY NEW.`user_id`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) OR NOT (BINARY OLD.`pre_aprobado_por` <=> BINARY NEW.`pre_aprobado_por`) OR NOT (BINARY OLD.`pre_aprobado_at` <=> BINARY NEW.`pre_aprobado_at`) OR NOT (BINARY OLD.`nota_preaprobacion` <=> BINARY NEW.`nota_preaprobacion`) OR NOT (BINARY OLD.`aprobado_por` <=> BINARY NEW.`aprobado_por`) OR NOT (BINARY OLD.`aprobado_at` <=> BINARY NEW.`aprobado_at`) OR NOT (BINARY OLD.`nota_aprobacion` <=> BINARY NEW.`nota_aprobacion`) OR NOT (BINARY OLD.`rechazado_por` <=> BINARY NEW.`rechazado_por`) OR NOT (BINARY OLD.`rechazado_at` <=> BINARY NEW.`rechazado_at`) OR NOT (BINARY OLD.`nota_rechazo` <=> BINARY NEW.`nota_rechazo`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesas_pago_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesas_pago_bd` BEFORE DELETE ON `promesas_pago` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_cuotas', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `promesa_cuotas` f0 WHERE f0.`promesa_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_operaciones', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `promesa_operaciones` f0 WHERE f0.`promesa_id` = OLD.`id` ORDER BY f0.id FOR UPDATE
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesas_pago', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_notifications_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_notifications_ai` AFTER INSERT ON `notifications` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'notifications', 'text', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_notifications_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_notifications_au` AFTER UPDATE ON `notifications` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'notifications', 'text', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`type` <=> BINARY NEW.`type`) OR NOT (BINARY OLD.`notifiable_type` <=> BINARY NEW.`notifiable_type`) OR NOT (BINARY OLD.`notifiable_id` <=> BINARY NEW.`notifiable_id`) OR NOT (BINARY OLD.`read_at` <=> BINARY NEW.`read_at`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'notifications', 'text', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_notifications_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_notifications_bd` BEFORE DELETE ON `notifications` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'notifications', 'text', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_cliente_cuenta_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_cliente_cuenta_ai` AFTER INSERT ON `ccd_cliente_cuenta` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_cliente_cuenta', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_cliente_cuenta_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_cliente_cuenta_au` AFTER UPDATE ON `ccd_cliente_cuenta` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_cliente_cuenta', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`ccd_cliente_id` <=> BINARY NEW.`ccd_cliente_id`) OR NOT (BINARY OLD.`cliente_cuenta_id` <=> BINARY NEW.`cliente_cuenta_id`) OR NOT (BINARY OLD.`estado` <=> BINARY NEW.`estado`) OR NOT (BINARY OLD.`metodo_verificacion` <=> BINARY NEW.`metodo_verificacion`) OR NOT (BINARY OLD.`evidencia` <=> BINARY NEW.`evidencia`) OR NOT (BINARY OLD.`confirmado_por_user_id` <=> BINARY NEW.`confirmado_por_user_id`) OR NOT (BINARY OLD.`confirmado_at` <=> BINARY NEW.`confirmado_at`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_cliente_cuenta', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_cliente_cuenta_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_ccd_cliente_cuenta_bd` BEFORE DELETE ON `ccd_cliente_cuenta` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'ccd_cliente_cuenta', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_cuotas_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesa_cuotas_ai` AFTER INSERT ON `promesa_cuotas` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_cuotas', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_cuotas_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesa_cuotas_au` AFTER UPDATE ON `promesa_cuotas` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_cuotas', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`promesa_id` <=> BINARY NEW.`promesa_id`) OR NOT (BINARY OLD.`nro` <=> BINARY NEW.`nro`) OR NOT (BINARY OLD.`fecha` <=> BINARY NEW.`fecha`) OR NOT (BINARY OLD.`monto` <=> BINARY NEW.`monto`) OR NOT (BINARY OLD.`es_balon` <=> BINARY NEW.`es_balon`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_cuotas', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_cuotas_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesa_cuotas_bd` BEFORE DELETE ON `promesa_cuotas` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_cuotas', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_operaciones_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesa_operaciones_ai` AFTER INSERT ON `promesa_operaciones` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_operaciones', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_operaciones_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesa_operaciones_au` AFTER UPDATE ON `promesa_operaciones` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_operaciones', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`promesa_id` <=> BINARY NEW.`promesa_id`) OR NOT (BINARY OLD.`operacion` <=> BINARY NEW.`operacion`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_operaciones', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_operaciones_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_promesa_operaciones_bd` BEFORE DELETE ON `promesa_operaciones` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'promesa_operaciones', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) 
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_fondos_ai` AFTER INSERT ON `fondos` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'fondos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_fondos_au` AFTER UPDATE ON `fondos` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN
        INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
        SELECT 'fondos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
        ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
        INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
        SELECT 'cosechas_fondos', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6) FROM `cosechas_fondos` f0 WHERE f0.`fondo_id` = NEW.`id` ORDER BY f0.id FOR UPDATE
        ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`codigo` <=> BINARY NEW.`codigo`) OR NOT (BINARY OLD.`etiqueta` <=> BINARY NEW.`etiqueta`) OR NOT (BINARY OLD.`nombre_legal` <=> BINARY NEW.`nombre_legal`) OR NOT (BINARY OLD.`cna_sufijo` <=> BINARY NEW.`cna_sufijo`) OR NOT (BINARY OLD.`es_default` <=> BINARY NEW.`es_default`) OR NOT (BINARY OLD.`activo` <=> BINARY NEW.`activo`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'fondos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_fondos_bd` BEFORE DELETE ON `fondos` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'fondos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cosechas_fondos_ai` AFTER INSERT ON `cosechas_fondos` FOR EACH ROW INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cosechas_fondos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cosechas_fondos_au` AFTER UPDATE ON `cosechas_fondos` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cosechas_fondos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`) OR NOT (BINARY OLD.`cosecha` <=> BINARY NEW.`cosecha`) OR NOT (BINARY OLD.`fondo_id` <=> BINARY NEW.`fondo_id`) OR NOT (BINARY OLD.`activo` <=> BINARY NEW.`activo`) OR NOT (BINARY OLD.`observacion` <=> BINARY NEW.`observacion`) OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`) OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cosechas_fondos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cosechas_fondos_bd` BEFORE DELETE ON `cosechas_fondos` FOR EACH ROW BEGIN
    INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
    SELECT 'cosechas_fondos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
    ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;
