-- ============================================================================
-- KP CRM Sync V3 - RUST-PROD-03 Esquema de Laboratorio (`kp_reportes_v16_test`)
-- Reproduce las estructuras productivas reales (Sección 20) con datos sintéticos.
-- ============================================================================

USE `kp_reportes_v16_test`;
SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 1. Columnas productivas sobre `asignaciones` en laboratorio (idempotente)
DELIMITER $$
DROP PROCEDURE IF EXISTS `sp_lab_add_col_if_missing`$$
CREATE PROCEDURE `sp_lab_add_col_if_missing`(
    IN p_table VARCHAR(64),
    IN p_col VARCHAR(64),
    IN p_def VARCHAR(512)
)
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = p_table
          AND COLUMN_NAME = p_col
    ) THEN
        SET @ddl = CONCAT('ALTER TABLE `', DATABASE(), '`.`', p_table, '` ADD COLUMN `', p_col, '` ', p_def);
        PREPARE stmt FROM @ddl;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
    END IF;
END$$
DELIMITER ;

CALL `sp_lab_add_col_if_missing`('asignaciones', 'CADENA', 'VARCHAR(150) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'TITULAR', 'VARCHAR(200) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'FLG_CLIENTES', 'TINYINT UNSIGNED NULL DEFAULT 1');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'TIPO_MONTO', 'VARCHAR(80) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ANIO_CASTIGO', 'SMALLINT UNSIGNED NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'DEPARTAMENTO', 'VARCHAR(80) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ZONA', 'VARCHAR(80) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'R_KAPITAL', 'VARCHAR(50) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'EDAD', 'TINYINT UNSIGNED NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'SEXO', 'VARCHAR(20) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ESTADO_CIVIL', 'VARCHAR(50) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'SEGMENTO', 'VARCHAR(100) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'SUBSEGMENTO', 'VARCHAR(100) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'MC', 'VARCHAR(100) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'SITUACION', 'VARCHAR(100) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'MEJOR_REACCION', 'VARCHAR(150) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ULTIMA_GESTION', 'VARCHAR(150) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'MEJOR_GESTION_OCTUBRE', 'VARCHAR(150) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'MEJOR_GESTION_NOVIEMBRE', 'VARCHAR(150) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'CEL1', 'VARCHAR(30) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'CEL2', 'VARCHAR(30) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'CEL3', 'VARCHAR(30) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ORIGEN', 'VARCHAR(100) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'CANAL', 'VARCHAR(100) NULL DEFAULT ''INTERNO''');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'T_CANAL', 'VARCHAR(100) NULL DEFAULT ''KP INVEST''');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'META', 'DECIMAL(18,2) NULL DEFAULT 0.00');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'INTERES', 'DECIMAL(18,2) NULL DEFAULT 0.00');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'DEUDA_TOTAL', 'DECIMAL(18,2) NULL DEFAULT 0.00');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ESTADO_PAGO', 'VARCHAR(80) NULL DEFAULT ''SINPAGOS''');

DROP PROCEDURE IF EXISTS `sp_lab_add_col_if_missing`;

-- 2. Estructuras productivas exactas (Sección 20)
DROP TABLE IF EXISTS `asignaciones_cuentas_apertura`;
CREATE TABLE `asignaciones_cuentas_apertura` (
    `periodo` INT NOT NULL,
    `reporte_id` BIGINT UNSIGNED NOT NULL,
    `cuenta_id` BIGINT UNSIGNED NOT NULL,
    `numdoc` VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `operacion` VARCHAR(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    PRIMARY KEY (`periodo`, `cuenta_id`),
    KEY `idx_aca_periodo_rep` (`periodo`, `reporte_id`),
    KEY `idx_aca_doc_op` (`numdoc`, `operacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

DROP TABLE IF EXISTS `asignaciones_pagos_historicos`;
CREATE TABLE `asignaciones_pagos_historicos` (
    `PERIODO` INT NOT NULL,
    `REPORTE_ID` BIGINT UNSIGNED NOT NULL,
    `PERIODO_PAGO` INT NOT NULL,
    `MONTO` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    PRIMARY KEY (`PERIODO`, `REPORTE_ID`, `PERIODO_PAGO`),
    KEY `idx_aph_periodo_pago` (`PERIODO`, `PERIODO_PAGO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

DROP TABLE IF EXISTS `asignaciones_metas`;
CREATE TABLE `asignaciones_metas` (
    `ID` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `PERIODO` INT NOT NULL,
    `TIPO_META` VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'COSECHA',
    `T_CANAL` VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `META` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ID`),
    KEY `idx_am_prod_lookup` (`PERIODO`, `T_CANAL`, `GESTOR`, `COSECHA`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

DROP TABLE IF EXISTS `asignaciones_metas_objetivos`;
CREATE TABLE `asignaciones_metas_objetivos` (
    `PERIODO` INT NOT NULL,
    `TIPO_META` VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'TOTAL',
    `T_CANAL` VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `META_TOTAL` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    PRIMARY KEY (`PERIODO`, `TIPO_META`, `T_CANAL`, `GESTOR`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

DROP TABLE IF EXISTS `asignaciones_catalogo_mc`;
CREATE TABLE `asignaciones_catalogo_mc` (
    `SITUACION` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `MC` ENUM('CD+','CD-','CI','NC','SG') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    PRIMARY KEY (`SITUACION`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. Aplicar migración aditiva canónica (tablas nuevas + 31 reglas + catálogo MC)
CREATE TABLE IF NOT EXISTS `asignaciones_metas_reglas` (
    `ID` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `PERIODO` INT NOT NULL,
    `T_CANAL` ENUM('KP INVEST','OUT','JUDICIAL') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `COSECHA_KEY` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci
        GENERATED ALWAYS AS (COALESCE(NULLIF(TRIM(`COSECHA`), ''), '__ALL__')) STORED NOT NULL,
    `ALCANCE` ENUM('POR_ASESOR','POR_EMPRESA_COSECHA','TODO_CANAL') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `META` DECIMAL(18,2) NOT NULL,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ID`),
    UNIQUE KEY `uq_amr_periodo_tcanal_cosecha` (`PERIODO`, `T_CANAL`, `COSECHA_KEY`),
    KEY `idx_amr_periodo_activo` (`PERIODO`, `ACTIVO`, `T_CANAL`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_asesores_elegibles` (
    `ID` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `PERIODO` INT NOT NULL,
    `T_CANAL` ENUM('KP INVEST','OUT') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ID`),
    UNIQUE KEY `uq_aae_periodo_tcanal_gestor` (`PERIODO`, `T_CANAL`, `GESTOR`),
    KEY `idx_aae_periodo_activo` (`PERIODO`, `ACTIVO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_metas_distribucion` (
    `PERIODO` INT NOT NULL,
    `REPORTE_ID` BIGINT UNSIGNED NOT NULL,
    `T_CANAL` VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `NUEVO_GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    `CAPITAL_CLIENTE` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `CAPITAL_TOTAL_GRUPO` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `META_GRUPO` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `META_ASIGNADA` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ES_META_CERO` TINYINT(1) NOT NULL DEFAULT 0,
    `MOTIVO_META_CERO` VARCHAR(60) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`PERIODO`, `REPORTE_ID`),
    KEY `idx_amd_grupo` (`PERIODO`, `T_CANAL`, `NUEVO_GESTOR`, `COSECHA`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_pagos_vinculados` (
    `PERIODO` INT NOT NULL,
    `PAGO_ID` BIGINT UNSIGNED NOT NULL,
    `REPORTE_ID` BIGINT UNSIGNED NULL DEFAULT NULL,
    `PERIODO_PAGO` INT NOT NULL,
    `FECHA_PAGO` DATE NOT NULL,
    `MONTO` DECIMAL(18,2) NOT NULL,
    `ESTADO_VINCULO` ENUM('VINCULADO','AMBIGUO','SIN_CORRESPONDENCIA','CARTERA_EXCLUIDA')
        CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `DETALLE` VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`PERIODO`, `PAGO_ID`),
    KEY `idx_apv_periodo_rep` (`PERIODO`, `REPORTE_ID`, `PERIODO_PAGO`),
    KEY `idx_apv_estado` (`PERIODO`, `ESTADO_VINCULO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_tipificaciones_desconocidas` (
    `PERIODO` INT NOT NULL,
    `TIPIFICACION` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `OCURRENCIAS` INT UNSIGNED NOT NULL DEFAULT 1,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`PERIODO`, `TIPIFICACION`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Vistas de laboratorio (manteniendo granularidad por ID en control y filtro KP INVEST en operativa)
CREATE OR REPLACE VIEW `vw_asignaciones_actualizadas` AS
SELECT
    a.`ID`,
    a.`PERIODO`,
    a.`DOCUMENTO`,
    a.`ENTIDAD`,
    a.`COSECHA`,
    a.`CANAL`,
    a.`T_CANAL`,
    a.`GESTOR_ASIGNADO`,
    a.`NUEVO_GESTOR`,
    COALESCE(NULLIF(TRIM(a.`NUEVO_GESTOR`), ''), a.`GESTOR_ASIGNADO`) AS `GESTOR_VIGENTE`,
    a.`FLG_CLIENTES`,
    a.`FLG_CUENTAS`,
    a.`DEUDA_CAPITAL`,
    a.`INTERES`,
    a.`DEUDA_TOTAL`,
    a.`META`,
    a.`ACUM_PAGO`,
    a.`ESTADO_PAGO`,
    a.`SEGMENTO`,
    a.`SUBSEGMENTO`,
    COALESCE(NULLIF(TRIM(a.`SITUACION`), ''), 'SIN GESTION') AS `SITUACION`,
    COALESCE(NULLIF(TRIM(a.`MC`), ''), cat.`MC`, 'SG') AS `MC`
FROM `asignaciones` a
LEFT JOIN `asignaciones_catalogo_mc` cat
    ON cat.`SITUACION` = a.`SITUACION`
   AND cat.`ACTIVO` = 1;

CREATE OR REPLACE VIEW `vw_asignaciones_control_actualizacion` AS
SELECT
    a.`ID`,
    a.`PERIODO`,
    a.`DOCUMENTO`,
    a.`ENTIDAD`,
    a.`COSECHA`,
    a.`T_CANAL`,
    a.`GESTOR_ASIGNADO`,
    a.`NUEVO_GESTOR`,
    CASE
        WHEN a.`NUEVO_GESTOR` IS NOT NULL AND TRIM(a.`NUEVO_GESTOR`) <> '' AND a.`NUEVO_GESTOR` <> a.`GESTOR_ASIGNADO`
        THEN 1 ELSE 0
    END AS `GESTOR_CAMBIADO`,
    a.`DEUDA_CAPITAL`,
    a.`META`,
    a.`ACUM_PAGO`,
    COALESCE(ph.`TOTAL_HISTORICO`, 0.00) AS `ACUM_PAGO_HISTORICO`,
    (a.`ACUM_PAGO` - COALESCE(ph.`TOTAL_HISTORICO`, 0.00)) AS `DIF_PAGO`
FROM `asignaciones` a
LEFT JOIN (
    SELECT `PERIODO`, `REPORTE_ID`, COALESCE(SUM(`MONTO`), 0.00) AS `TOTAL_HISTORICO`
    FROM `asignaciones_pagos_historicos`
    GROUP BY `PERIODO`, `REPORTE_ID`
) ph ON ph.`PERIODO` = a.`PERIODO` AND ph.`REPORTE_ID` = a.`ID`;

CREATE OR REPLACE VIEW `vw_data_operativa_kp` AS
SELECT
    a.`ID`,
    a.`PERIODO`,
    a.`DOCUMENTO` AS `NRO_DOC_TIT`,
    a.`TITULAR`,
    a.`ENTIDAD`,
    a.`COSECHA`,
    a.`CANAL`,
    a.`T_CANAL`,
    a.`GESTOR_ASIGNADO`,
    a.`NUEVO_GESTOR`,
    a.`META`,
    a.`DEUDA_CAPITAL` AS `CAPITAL`,
    a.`INTERES`,
    a.`DEUDA_TOTAL`,
    a.`SEGMENTO`,
    a.`SUBSEGMENTO`,
    COALESCE(NULLIF(TRIM(a.`SITUACION`), ''), 'SIN GESTION') AS `SITUACION`,
    COALESCE(NULLIF(TRIM(a.`MC`), ''), cat.`MC`, 'SG') AS `MC`,
    COALESCE(NULLIF(TRIM(a.`MEJOR_REACCION`), ''), 'SIN GESTION') AS `MEJOR_REACCION`,
    COALESCE(NULLIF(TRIM(a.`ULTIMA_GESTION`), ''), 'SIN GESTION') AS `ULTIMA_GESTION`,
    COALESCE(NULLIF(TRIM(a.`MEJOR_GESTION_NOVIEMBRE`), ''), 'SIN GESTION') AS `MEJOR GESTION NOVIEMBRE`,
    a.`CEL1`,
    a.`CEL2`,
    a.`CEL3`,
    a.`ACUM_PAGO`,
    a.`ESTADO_PAGO`
FROM `asignaciones` a
LEFT JOIN `asignaciones_catalogo_mc` cat
    ON cat.`SITUACION` = a.`SITUACION`
   AND cat.`ACTIVO` = 1
WHERE a.`T_CANAL` = 'KP INVEST'
  AND UPPER(TRIM(COALESCE(a.`NUEVO_GESTOR`, ''))) NOT IN ('FALLECIDO', 'FALLECIDOS', 'ARMANDO CAMONES');
