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
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ACUM_2024', 'DECIMAL(18,2) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'ACUM_2025', 'DECIMAL(18,2) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'PAG_FEB26', 'DECIMAL(18,2) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'PAG_OCT26', 'DECIMAL(18,2) NULL DEFAULT NULL');
CALL `sp_lab_add_col_if_missing`('asignaciones', 'PAG_NOV26', 'DECIMAL(18,2) NULL DEFAULT NULL');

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

-- ============================================================================
-- RUST-PROD-05: Tablas ligeras y vistas de consumo Power Query (laboratorio)
-- ============================================================================

SET @has_idx_pq_lab := (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'asignaciones'
      AND INDEX_NAME = 'idx_asig_periodo_id'
);
SET @sql_idx_pq_lab := IF(
    @has_idx_pq_lab = 0,
    'ALTER TABLE `asignaciones` ADD KEY `idx_asig_periodo_id` (`PERIODO`, `ID`)',
    'SELECT 1'
);
PREPARE stmt_idx_pq_lab FROM @sql_idx_pq_lab;
EXECUTE stmt_idx_pq_lab;
DEALLOCATE PREPARE stmt_idx_pq_lab;

CREATE TABLE IF NOT EXISTS `asignaciones_cosechas_fechas` (
    `ENTIDAD` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `FECHA_COMPRA` DATE NOT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ENTIDAD`, `COSECHA`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_periodo_metadata` (
    `PERIODO` INT UNSIGNED NOT NULL,
    `ANIOS_COMPLETOS_HASTA` SMALLINT UNSIGNED NOT NULL,
    `TIENE_PARCIAL` TINYINT(1) NOT NULL DEFAULT 1,
    `ETIQUETA_MEJOR_GESTION_MES_ANT` VARCHAR(48) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ETIQUETA_ACUM_PARCIAL` VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `ETIQUETA_PAG_M6` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ETIQUETA_PAG_M5` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ETIQUETA_PAG_M4` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ETIQUETA_PAG_M3` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ETIQUETA_PAG_M2` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ETIQUETA_PAG_M1` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `PERIODO_M6` INT UNSIGNED NOT NULL,
    `PERIODO_M5` INT UNSIGNED NOT NULL,
    `PERIODO_M4` INT UNSIGNED NOT NULL,
    `PERIODO_M3` INT UNSIGNED NOT NULL,
    `PERIODO_M2` INT UNSIGNED NOT NULL,
    `PERIODO_M1` INT UNSIGNED NOT NULL,
    `ETIQUETA_ESTADO_M1` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`PERIODO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_pagos_anuales_pq` (
    `PERIODO` INT UNSIGNED NOT NULL,
    `REPORTE_ID` BIGINT UNSIGNED NOT NULL,
    `ANIO` SMALLINT UNSIGNED NOT NULL,
    `ETIQUETA` VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ES_PARCIAL` TINYINT(1) NOT NULL DEFAULT 0,
    `MONTO` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    PRIMARY KEY (`PERIODO`, `REPORTE_ID`, `ANIO`),
    KEY `idx_pq_anual_periodo_etiqueta` (`PERIODO`, `ANIO`, `ETIQUETA`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_pagos_resumen_pq` (
    `PERIODO` INT UNSIGNED NOT NULL,
    `REPORTE_ID` BIGINT UNSIGNED NOT NULL,
    `ACUM_ANIOS_COMPLETOS` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_PARCIAL_VENTANA` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `PAG_M6` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `PAG_M5` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `PAG_M4` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `PAG_M3` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `PAG_M2` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `PAG_M1` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_PAGO` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ETIQUETA_ESTADO_M1` VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    PRIMARY KEY (`PERIODO`, `REPORTE_ID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_gestiones_mensuales` (
    `PERIODO` INT UNSIGNED NOT NULL,
    `REPORTE_ID` BIGINT UNSIGNED NOT NULL,
    `PERIODO_GESTION` INT UNSIGNED NOT NULL,
    `MEJOR_REACCION` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `ULTIMA_GESTION` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `MEJOR_GESTION_MES_ANT` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`PERIODO`, `REPORTE_ID`),
    KEY `idx_gm_periodo_gestion` (`PERIODO`, `PERIODO_GESTION`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_metas_recalc_pendientes` (
    `PERIODO` INT UNSIGNED NOT NULL,
    `T_CANAL` VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `NUEVO_GESTOR` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `COSECHA_KEY` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    `ESTADO` ENUM('pending', 'done') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'pending',
    `RUN_ID` CHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`PERIODO`, `T_CANAL`, `NUEVO_GESTOR`, `COSECHA_KEY`),
    KEY `idx_mrp_estado` (`PERIODO`, `ESTADO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_powerquery` AS
SELECT
    a.`PERIODO` AS `PERIODO`,
    a.`ID` AS `ID`,
    a.`CADENA` AS `CADENA`,
    cf.`FECHA_COMPRA` AS `FECHA_COMPRA`,
    a.`DOCUMENTO` AS `NRO_DOC_TIT`,
    a.`TITULAR` AS `TITULAR`,
    COALESCE(a.`FLG_CLIENTES`, 1) AS `SIG_CLIT.`,
    COALESCE(a.`FLG_CUENTAS`, 1) AS `CANT._CTAS.`,
    a.`TIPO_MONTO` AS `TIPO_MONTO`,
    a.`ANIO_CASTIGO` AS `AÑO_CAST.`,
    a.`DEPARTAMENTO` AS `DPTO.`,
    a.`ZONA` AS `ZONA`,
    a.`R_KAPITAL` AS `R_KAPITAL`,
    a.`EDAD` AS `EDAD`,
    a.`SEXO` AS `SEXO`,
    a.`ESTADO_CIVIL` AS `ESTADO CIVIL`,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS `SEGMENTO`,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS `SUBSEGMENTO`,
    COALESCE(NULLIF(TRIM(a.`MC`), ''), 'SG') AS `MC`,
    COALESCE(NULLIF(TRIM(a.`SITUACION`), ''), 'SIN GESTION') AS `SITUACION`,
    COALESCE(NULLIF(TRIM(gm.`MEJOR_REACCION`), ''), NULLIF(TRIM(a.`MEJOR_REACCION`), ''), 'SIN GESTION') AS `MEJOR REACCION`,
    COALESCE(NULLIF(TRIM(gm.`ULTIMA_GESTION`), ''), NULLIF(TRIM(a.`ULTIMA_GESTION`), ''), 'SIN GESTION') AS `ULTIMA GESTION`,
    COALESCE(NULLIF(TRIM(gm.`MEJOR_GESTION_MES_ANT`), ''), 'SIN GESTION') AS `MEJOR_GESTION_MES_ANT`,
    a.`CEL1` AS `CEL1`,
    a.`CEL2` AS `CEL2`,
    a.`CEL3` AS `CEL3`,
    a.`ORIGEN` AS `ORIGEN`,
    a.`ENTIDAD` AS `ENTIDAD`,
    a.`COSECHA` AS `COSECHA`,
    a.`CANAL` AS `CANAL`,
    a.`T_CANAL` AS `T_CANAL`,
    a.`GESTOR_ASIGNADO` AS `GESTOR_ASIGNADO`,
    COALESCE(NULLIF(TRIM(a.`NUEVO_GESTOR`), ''), a.`GESTOR_ASIGNADO`) AS `NUEVO_GESTOR`,
    COALESCE(a.`META`, 0.00) AS `META`,
    COALESCE(a.`DEUDA_CAPITAL`, 0.00) AS `CAPITAL`,
    COALESCE(a.`INTERES`, 0.00) AS `INTERES`,
    COALESCE(a.`DEUDA_TOTAL`, 0.00) AS `DEUDA_TOTAL`,
    COALESCE(pq.`ACUM_ANIOS_COMPLETOS`, 0.00) AS `ACUM_ANIOS_COMPLETOS`,
    COALESCE(pq.`ACUM_PARCIAL_VENTANA`, 0.00) AS `ACUM_PARCIAL_VENTANA`,
    COALESCE(pq.`PAG_M6`, 0.00) AS `PAG_M6`,
    COALESCE(pq.`PAG_M5`, 0.00) AS `PAG_M5`,
    COALESCE(pq.`PAG_M4`, 0.00) AS `PAG_M4`,
    COALESCE(pq.`PAG_M3`, 0.00) AS `PAG_M3`,
    COALESCE(pq.`PAG_M2`, 0.00) AS `PAG_M2`,
    COALESCE(pq.`PAG_M1`, 0.00) AS `PAG_M1`,
    COALESCE(pq.`ACUM_PAGO`, a.`ACUM_PAGO`, 0.00) AS `ACUM_PAGO`,
    COALESCE(NULLIF(TRIM(a.`ESTADO_PAGO`), ''), 'SINPAGOS') AS `ESTADO_PAGO`
FROM `asignaciones` a
LEFT JOIN `asignaciones_cosechas_fechas` cf
    ON cf.`ENTIDAD` = COALESCE(a.`ENTIDAD`, '')
   AND cf.`COSECHA` = COALESCE(a.`COSECHA`, '')
LEFT JOIN `asignaciones_gestiones_mensuales` gm
    ON gm.`PERIODO` = a.`PERIODO`
   AND gm.`REPORTE_ID` = a.`ID`
LEFT JOIN `asignaciones_pagos_resumen_pq` pq
    ON pq.`PERIODO` = a.`PERIODO`
   AND pq.`REPORTE_ID` = a.`ID`;

CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_powerquery_vigente` AS
SELECT v.*
FROM `vw_asignaciones_powerquery` v
WHERE v.`PERIODO` = CAST(DATE_FORMAT(DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 HOUR), '%Y%m') AS UNSIGNED);

CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_pagos_anuales_pq` AS
SELECT
    `PERIODO`,
    `REPORTE_ID`,
    `ANIO`,
    `ETIQUETA`,
    `ES_PARCIAL`,
    `MONTO`
FROM `asignaciones_pagos_anuales_pq`;

CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_powerquery_metadata` AS
SELECT
    `PERIODO`,
    `ANIOS_COMPLETOS_HASTA`,
    `TIENE_PARCIAL`,
    `ETIQUETA_MEJOR_GESTION_MES_ANT`,
    `ETIQUETA_ACUM_PARCIAL`,
    `ETIQUETA_PAG_M6`,
    `ETIQUETA_PAG_M5`,
    `ETIQUETA_PAG_M4`,
    `ETIQUETA_PAG_M3`,
    `ETIQUETA_PAG_M2`,
    `ETIQUETA_PAG_M1`,
    `PERIODO_M6`,
    `PERIODO_M5`,
    `PERIODO_M4`,
    `PERIODO_M3`,
    `PERIODO_M2`,
    `PERIODO_M1`,
    `ETIQUETA_ESTADO_M1`
FROM `asignaciones_periodo_metadata`;
