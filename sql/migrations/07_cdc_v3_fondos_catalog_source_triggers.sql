-- ============================================================================
-- KP CRM Sync V3 — Migración Origen Hostinger (`u480021566_kpinvest_bd`)
-- Instala triggers CDC v3 para `fondos` y `cosechas_fondos`, encola filas
-- iniciales existentes en `crm_sync_dirty_v3` y actualiza `manifest_sha256`
-- SIN rotar `epoch` (conserva baseline existente sin re-bootstrap completo).
--
-- Manifest SHA-256 anterior: 65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c
-- Manifest SHA-256 nuevo:    31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4
--
-- IMPORTANTE:
--   1. Detener `kp-crm-sync-rust.timer` en VPS ANTES de ejecutar este script.
--   2. Confirmar que `fondos` y `cosechas_fondos` existen en `u480021566_kpinvest_bd`
--      (migración Laravel `2026_12_16_000001_create_fondos_catalog_tables.php`).
-- ============================================================================

DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_fondos_ai` AFTER INSERT ON `fondos` FOR EACH ROW
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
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
        -- Propagar ON UPDATE CASCADE hacia cosechas_fondos si cambia fondos.id
        INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
        SELECT 'cosechas_fondos', 'uint', CAST(f0.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
        FROM `cosechas_fondos` f0 WHERE f0.`fondo_id` = NEW.`id` ORDER BY f0.id FOR UPDATE
        ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`)
        OR NOT (BINARY OLD.`codigo` <=> BINARY NEW.`codigo`)
        OR NOT (BINARY OLD.`etiqueta` <=> BINARY NEW.`etiqueta`)
        OR NOT (BINARY OLD.`nombre_legal` <=> BINARY NEW.`nombre_legal`)
        OR NOT (BINARY OLD.`cna_sufijo` <=> BINARY NEW.`cna_sufijo`)
        OR NOT (BINARY OLD.`es_default` <=> BINARY NEW.`es_default`)
        OR NOT (BINARY OLD.`activo` <=> BINARY NEW.`activo`)
        OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`)
        OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`)
    THEN
        INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
        SELECT 'fondos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
        ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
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
CREATE TRIGGER `crm_cdc_v3_cosechas_fondos_ai` AFTER INSERT ON `cosechas_fondos` FOR EACH ROW
INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
SELECT 'cosechas_fondos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc)$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v3_cosechas_fondos_au` AFTER UPDATE ON `cosechas_fondos` FOR EACH ROW BEGIN
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN
        INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
        SELECT 'cosechas_fondos', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
        ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
    IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`)
        OR NOT (BINARY OLD.`cosecha` <=> BINARY NEW.`cosecha`)
        OR NOT (BINARY OLD.`fondo_id` <=> BINARY NEW.`fondo_id`)
        OR NOT (BINARY OLD.`activo` <=> BINARY NEW.`activo`)
        OR NOT (BINARY OLD.`observacion` <=> BINARY NEW.`observacion`)
        OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`)
        OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`)
    THEN
        INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
        SELECT 'cosechas_fondos', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
        ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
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

-- Encolar filas iniciales existentes (padre -> hija) para replicación incremental sin re-bootstrap
INSERT INTO `crm_sync_dirty_v3` (`tabla`, `tipo_clave`, `fila_id`, `revision`, `fecha_utc`)
SELECT 'fondos', 'uint', CAST(`id` AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
FROM `fondos`
ON DUPLICATE KEY UPDATE `revision` = VALUES(`revision`), `fecha_utc` = VALUES(`fecha_utc`);

INSERT INTO `crm_sync_dirty_v3` (`tabla`, `tipo_clave`, `fila_id`, `revision`, `fecha_utc`)
SELECT 'cosechas_fondos', 'uint', CAST(`id` AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
FROM `cosechas_fondos`
ON DUPLICATE KEY UPDATE `revision` = VALUES(`revision`), `fecha_utc` = VALUES(`fecha_utc`);

-- Actualizar manifest_sha256 SIN rotar epoch
UPDATE `crm_sync_state_v3`
SET `manifest_sha256` = '31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4'
WHERE `id` = 1;
