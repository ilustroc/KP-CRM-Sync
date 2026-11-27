-- ============================================================================
-- Inicialización de Origen MariaDB (Contrato Definitivo Laravel CDC v1)
-- ============================================================================

CREATE DATABASE IF NOT EXISTS `u480021566_kpinvest_bd`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE DATABASE IF NOT EXISTS `u480021566_prueba`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

GRANT ALL PRIVILEGES ON `u480021566_kpinvest_bd`.* TO 'kp_sync_source'@'%';
GRANT ALL PRIVILEGES ON `u480021566_prueba`.* TO 'kp_sync_source'@'%';
FLUSH PRIVILEGES;

USE `u480021566_kpinvest_bd`;

-- 1. users
CREATE TABLE IF NOT EXISTS `users` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `name` varchar(255) NOT NULL,
  `email` varchar(255) NOT NULL,
  `role` enum('administrador','supervisor','asesor','sistemas','soporte','usuario') NOT NULL DEFAULT 'usuario',
  `supervisor_id` bigint(20) UNSIGNED DEFAULT NULL,
  `email_verified_at` timestamp NULL DEFAULT NULL,
  `password` varchar(255) NOT NULL,
  `remember_token` varchar(100) DEFAULT NULL,
  `active` tinyint(1) NOT NULL DEFAULT 1,
  `is_active` tinyint(1) NOT NULL DEFAULT 1,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `users_email_unique` (`email`),
  KEY `users_supervisor_id_idx` (`supervisor_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. clientes_cuentas
CREATE TABLE IF NOT EXISTS `clientes_cuentas` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `numdoc` varchar(30) DEFAULT NULL,
  `cuenta` varchar(50) DEFAULT NULL,
  `nombre` varchar(180) DEFAULT NULL,
  `dpto` varchar(80) DEFAULT NULL,
  `operacion` varchar(50) DEFAULT NULL,
  `entidad` varchar(120) DEFAULT NULL,
  `producto` varchar(120) DEFAULT NULL,
  `cosecha` varchar(120) DEFAULT NULL,
  `moneda` varchar(10) DEFAULT NULL,
  `fecha_compra` date DEFAULT NULL,
  `fecha_castigo` date DEFAULT NULL,
  `deuda_capital` decimal(18,2) DEFAULT NULL,
  `interes` decimal(18,2) DEFAULT NULL,
  `deuda_total` decimal(18,2) DEFAULT NULL,
  `direccion` varchar(200) DEFAULT NULL,
  `provincia` varchar(80) DEFAULT NULL,
  `distrito` varchar(80) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `idx_cc_numdoc_search` (`numdoc`,`entidad`,`moneda`,`deuda_total`,`deuda_capital`),
  KEY `idx_cc_numdoc` (`numdoc`),
  KEY `idx_cc_operacion` (`operacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. asignar_clientes (Esquema completo real con las 4 FKs ON DELETE SET NULL)
CREATE TABLE IF NOT EXISTS `asignar_clientes` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `numdoc` varchar(20) NOT NULL,
  `operacion` varchar(50) NOT NULL,
  `cliente_cuenta_id` bigint(20) UNSIGNED DEFAULT NULL,
  `name` varchar(150) NOT NULL,
  `solicitante_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `asesor_destino_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `fecha_solicitud` datetime DEFAULT NULL,
  `motivo` varchar(255) DEFAULT NULL,
  `estado` enum('pendiente','aprobada','rechazada') NOT NULL DEFAULT 'pendiente',
  `aprobado_por_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `fecha_aprobacion` datetime DEFAULT NULL,
  `observacion_resolucion` text DEFAULT NULL,
  `origen` enum('manual','automatica','carga_masiva') NOT NULL DEFAULT 'manual',
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `asignar_clientes_numdoc_index` (`numdoc`),
  KEY `asignar_clientes_operacion_index` (`operacion`),
  KEY `asignar_clientes_name_index` (`name`),
  KEY `fk_ac_cliente_cuenta` (`cliente_cuenta_id`),
  KEY `fk_ac_solicitante` (`solicitante_user_id`),
  KEY `fk_ac_asesor` (`asesor_destino_user_id`),
  KEY `fk_ac_aprobador` (`aprobado_por_user_id`),
  CONSTRAINT `fk_ac_cliente_cuenta` FOREIGN KEY (`cliente_cuenta_id`) REFERENCES `clientes_cuentas` (`id`) ON DELETE SET NULL,
  CONSTRAINT `fk_ac_solicitante` FOREIGN KEY (`solicitante_user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  CONSTRAINT `fk_ac_asesor` FOREIGN KEY (`asesor_destino_user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  CONSTRAINT `fk_ac_aprobador` FOREIGN KEY (`aprobado_por_user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. crm_sync_dirty (Contrato definitivo Laravel)
CREATE TABLE IF NOT EXISTS `crm_sync_dirty` (
  `tabla` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `fila_id` bigint(20) UNSIGNED NOT NULL,
  `revision` char(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `fecha_utc` datetime(6) NOT NULL,
  PRIMARY KEY (`tabla`, `fila_id`),
  UNIQUE KEY `crm_sync_revision` (`revision`),
  KEY `crm_sync_poll` (`fecha_utc`, `tabla`, `fila_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. crm_sync_state
CREATE TABLE IF NOT EXISTS `crm_sync_state` (
  `id` tinyint(3) UNSIGNED NOT NULL,
  `epoch` char(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `capture_active` tinyint(3) UNSIGNED NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO `crm_sync_state` (`id`, `epoch`, `capture_active`)
VALUES (1, '00000000-0000-0000-0000-000000000001', 1)
ON DUPLICATE KEY UPDATE `capture_active` = 1;

-- 6. Stored Procedure crm_sync_ack_v1
DROP PROCEDURE IF EXISTS `crm_sync_ack_v1`;
DELIMITER $$
CREATE PROCEDURE `crm_sync_ack_v1`(
    IN p_epoch CHAR(36) CHARACTER SET ascii COLLATE ascii_bin,
    IN p_tabla VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
    IN p_fila_id BIGINT UNSIGNED,
    IN p_revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin
) MODIFIES SQL DATA SQL SECURITY DEFINER
BEGIN
    DELETE d FROM crm_sync_dirty d JOIN crm_sync_state s ON s.id = 1
    WHERE s.capture_active = 1 AND s.epoch = p_epoch
      AND d.tabla = p_tabla AND d.fila_id = p_fila_id AND d.revision = p_revision;
    SELECT ROW_COUNT() AS confirmed;
END$$
DELIMITER ;

-- 7. Triggers Oficiales Laravel CDC v1
DROP TRIGGER IF EXISTS `crm_cdc_v1_asignar_clientes_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_asignar_clientes_ai` AFTER INSERT ON `asignar_clientes` FOR EACH ROW
BEGIN
    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    VALUES ('asignar_clientes', NEW.id, UUID(), UTC_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_asignar_clientes_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_asignar_clientes_au` AFTER UPDATE ON `asignar_clientes` FOR EACH ROW
BEGIN
    IF OLD.id <> NEW.id THEN
        INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
        VALUES ('asignar_clientes', OLD.id, UUID(), UTC_TIMESTAMP(6))
        ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) OR
       NOT (BINARY OLD.numdoc <=> BINARY NEW.numdoc) OR
       NOT (BINARY OLD.operacion <=> BINARY NEW.operacion) OR
       NOT (BINARY OLD.cliente_cuenta_id <=> BINARY NEW.cliente_cuenta_id) OR
       NOT (BINARY OLD.name <=> BINARY NEW.name) OR
       NOT (BINARY OLD.solicitante_user_id <=> BINARY NEW.solicitante_user_id) OR
       NOT (BINARY OLD.asesor_destino_user_id <=> BINARY NEW.asesor_destino_user_id) OR
       NOT (BINARY OLD.fecha_solicitud <=> BINARY NEW.fecha_solicitud) OR
       NOT (BINARY OLD.motivo <=> BINARY NEW.motivo) OR
       NOT (BINARY OLD.estado <=> BINARY NEW.estado) OR
       NOT (BINARY OLD.aprobado_por_user_id <=> BINARY NEW.aprobado_por_user_id) OR
       NOT (BINARY OLD.fecha_aprobacion <=> BINARY NEW.fecha_aprobacion) OR
       NOT (BINARY OLD.observacion_resolucion <=> BINARY NEW.observacion_resolucion) OR
       NOT (BINARY OLD.origen <=> BINARY NEW.origen) OR
       NOT (BINARY OLD.created_at <=> BINARY NEW.created_at) OR
       NOT (BINARY OLD.updated_at <=> BINARY NEW.updated_at) THEN
        INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
        VALUES ('asignar_clientes', NEW.id, UUID(), UTC_TIMESTAMP(6))
        ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_asignar_clientes_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_asignar_clientes_bd` BEFORE DELETE ON `asignar_clientes` FOR EACH ROW
BEGIN
    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    VALUES ('asignar_clientes', OLD.id, UUID(), UTC_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_clientes_cuentas_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_clientes_cuentas_ai` AFTER INSERT ON `clientes_cuentas` FOR EACH ROW
BEGIN
    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    VALUES ('clientes_cuentas', NEW.id, UUID(), UTC_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_clientes_cuentas_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_clientes_cuentas_au` AFTER UPDATE ON `clientes_cuentas` FOR EACH ROW
BEGIN
    IF OLD.id <> NEW.id THEN
        INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
        VALUES ('clientes_cuentas', OLD.id, UUID(), UTC_TIMESTAMP(6))
        ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) OR
       NOT (BINARY OLD.numdoc <=> BINARY NEW.numdoc) OR
       NOT (BINARY OLD.cuenta <=> BINARY NEW.cuenta) OR
       NOT (BINARY OLD.nombre <=> BINARY NEW.nombre) OR
       NOT (BINARY OLD.operacion <=> BINARY NEW.operacion) OR
       NOT (BINARY OLD.entidad <=> BINARY NEW.entidad) OR
       NOT (BINARY OLD.producto <=> BINARY NEW.producto) OR
       NOT (BINARY OLD.cosecha <=> BINARY NEW.cosecha) THEN
        INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
        VALUES ('clientes_cuentas', NEW.id, UUID(), UTC_TIMESTAMP(6))
        ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_clientes_cuentas_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_clientes_cuentas_bd` BEFORE DELETE ON `clientes_cuentas` FOR EACH ROW
BEGIN
    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', id, UUID(), UTC_TIMESTAMP(6)
    FROM asignar_clientes WHERE cliente_cuenta_id = OLD.id ORDER BY id FOR UPDATE
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);

    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    VALUES ('clientes_cuentas', OLD.id, UUID(), UTC_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_users_ai`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_users_ai` AFTER INSERT ON `users` FOR EACH ROW
BEGIN
    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    VALUES ('users', NEW.id, UUID(), UTC_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_users_au`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_users_au` AFTER UPDATE ON `users` FOR EACH ROW
BEGIN
    IF OLD.id <> NEW.id THEN
        INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
        VALUES ('users', OLD.id, UUID(), UTC_TIMESTAMP(6))
        ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
    IF NOT (BINARY OLD.id <=> BINARY NEW.id) OR
       NOT (BINARY OLD.name <=> BINARY NEW.name) OR
       NOT (BINARY OLD.role <=> BINARY NEW.role) OR
       NOT (BINARY OLD.active <=> BINARY NEW.active) THEN
        INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
        VALUES ('users', NEW.id, UUID(), UTC_TIMESTAMP(6))
        ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
    END IF;
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS `crm_cdc_v1_users_bd`;
DELIMITER $$
CREATE TRIGGER `crm_cdc_v1_users_bd` BEFORE DELETE ON `users` FOR EACH ROW
BEGIN
    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', id, UUID(), UTC_TIMESTAMP(6)
    FROM asignar_clientes WHERE solicitante_user_id = OLD.id ORDER BY id FOR UPDATE
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);

    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', id, UUID(), UTC_TIMESTAMP(6)
    FROM asignar_clientes WHERE asesor_destino_user_id = OLD.id ORDER BY id FOR UPDATE
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);

    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    SELECT 'asignar_clientes', id, UUID(), UTC_TIMESTAMP(6)
    FROM asignar_clientes WHERE aprobado_por_user_id = OLD.id ORDER BY id FOR UPDATE
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);

    INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc)
    VALUES ('users', OLD.id, UUID(), UTC_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE revision = VALUES(revision), fecha_utc = VALUES(fecha_utc);
END$$
DELIMITER ;
