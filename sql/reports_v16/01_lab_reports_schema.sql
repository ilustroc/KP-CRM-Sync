-- ============================================================================
-- KP CRM Sync V3 - RUST-REPORT-01 Esquema Sintético de Reportes de Laboratorio
-- Base de datos aislada: kp_reportes_v16_test
-- Espejo estructural compatible con sp_refresh_nuevo_gestor_202612
-- ============================================================================

CREATE DATABASE IF NOT EXISTS `kp_reportes_v16_test`
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE `kp_reportes_v16_test`;

CREATE TABLE IF NOT EXISTS `kp_reportes_v16_test`.`asignaciones` (
  `ID` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `PERIODO` INT NOT NULL,
  `DOCUMENTO` VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `ENTIDAD` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `GESTOR_ASIGNADO` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'SIN ASIGNAR',
  `NUEVO_GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `CANAL` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT 'INTERNO',
  `T_CANAL` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT 'KP INVEST',
  `FLG_CUENTAS` INT NOT NULL DEFAULT 1,
  `DEUDA_CAPITAL` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
  `ACUM_PAGO` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
  PRIMARY KEY (`ID`),
  KEY `idx_asig_periodo_doc_ent_cos` (`PERIODO`, `DOCUMENTO`, `ENTIDAD`, `COSECHA`),
  KEY `idx_asig_doc_periodo` (`DOCUMENTO`, `PERIODO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `kp_reportes_v16_test`.`asignaciones_excluidas_202612` (
  `ID` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `PERIODO` INT NOT NULL,
  `DOCUMENTO` VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `ENTIDAD` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `GESTOR_ASIGNADO` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'SIN ASIGNAR',
  `NUEVO_GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `CANAL` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT 'INTERNO',
  `T_CANAL` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT 'KP INVEST',
  `FLG_CUENTAS` INT NOT NULL DEFAULT 1,
  `DEUDA_CAPITAL` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
  `ACUM_PAGO` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
  PRIMARY KEY (`ID`),
  KEY `idx_asig_exc_periodo_doc_ent_cos` (`PERIODO`, `DOCUMENTO`, `ENTIDAD`, `COSECHA`),
  KEY `idx_asig_exc_doc_periodo` (`DOCUMENTO`, `PERIODO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `kp_reportes_v16_test`.`asignaciones_log_gestores` (
  `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `run_id` CHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `periodo` INT NOT NULL,
  `reporte_id` BIGINT UNSIGNED NOT NULL,
  `documento` VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `cosecha` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `gestor_anterior` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `gestor_nuevo` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
  `fecha_cambio` DATETIME(6) NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_log_run` (`run_id`),
  KEY `idx_log_periodo_reporte` (`periodo`, `reporte_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `kp_reportes_v16_test`.`asignaciones_catalogo_canales` (
  `ID` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `GESTOR_NORM` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci
    GENERATED ALWAYS AS (UPPER(TRIM(REPLACE(`GESTOR`, CONVERT(0xC2A0 USING utf8mb4), ' ')))) STORED NOT NULL,
  `CANAL` ENUM('INTERNO','EXTERNO') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `T_CANAL` ENUM('KP INVEST','OUT','JUDICIAL') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
  `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`ID`),
  UNIQUE KEY `uq_acc_gestor_norm` (`GESTOR_NORM`),
  KEY `idx_acc_activo_tcanal` (`ACTIVO`, `T_CANAL`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO `kp_reportes_v16_test`.`asignaciones_catalogo_canales` (`GESTOR`, `CANAL`, `T_CANAL`, `ACTIVO`) VALUES
  ('ESCALL', 'EXTERNO', 'OUT', 1),
  ('BKC', 'EXTERNO', 'OUT', 1),
  ('JyC', 'EXTERNO', 'OUT', 1),
  ('Financobro', 'EXTERNO', 'OUT', 1),
  ('Gisella Gaona', 'EXTERNO', 'OUT', 1),
  ('Alfredo Takach', 'INTERNO', 'JUDICIAL', 1),
  ('Susana Alvarado', 'INTERNO', 'JUDICIAL', 1),
  ('BOLSA', 'INTERNO', 'KP INVEST', 1);
