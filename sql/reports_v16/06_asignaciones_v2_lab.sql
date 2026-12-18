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

-- 6. Catálogo oficial DEPARTAMENTO -> ZONA, alias, espejo sintético `kp_gold.search_direcciones`
--    y procedimiento `sp_refresh_departamento_zona` para pruebas de integración en laboratorio
CREATE DATABASE IF NOT EXISTS `kp_gold`
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `kp_gold`.`search_direcciones` (
    `address_id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `documento` VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `departamento` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `provincia` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `distrito` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `direccion` VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `procedencia_anio` INT NULL DEFAULT NULL,
    `data_procedencia` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `updated_at` DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (`address_id`),
    KEY `idx_sd_documento` (`documento`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

USE `kp_reportes_v16_test`;

CREATE TABLE IF NOT EXISTS `kp_reportes_v16_test`.`asignaciones_departamentos_zonas` (
    `DEPARTAMENTO` VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ZONA` ENUM('NORTE','CENTRO','SUR','ESTE') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`DEPARTAMENTO`),
    KEY `idx_adz_zona` (`ZONA`, `ACTIVO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO `kp_reportes_v16_test`.`asignaciones_departamentos_zonas` (`DEPARTAMENTO`, `ZONA`, `ACTIVO`) VALUES
    ('ANCASH', 'NORTE', 1),
    ('CAJAMARCA', 'NORTE', 1),
    ('LA LIBERTAD', 'NORTE', 1),
    ('LAMBAYEQUE', 'NORTE', 1),
    ('PIURA', 'NORTE', 1),
    ('TUMBES', 'NORTE', 1),
    ('AYACUCHO', 'CENTRO', 1),
    ('CALLAO', 'CENTRO', 1),
    ('HUANCAVELICA', 'CENTRO', 1),
    ('HUANUCO', 'CENTRO', 1),
    ('JUNIN', 'CENTRO', 1),
    ('LIMA', 'CENTRO', 1),
    ('PASCO', 'CENTRO', 1),
    ('APURIMAC', 'SUR', 1),
    ('AREQUIPA', 'SUR', 1),
    ('CUSCO', 'SUR', 1),
    ('ICA', 'SUR', 1),
    ('MOQUEGUA', 'SUR', 1),
    ('PUNO', 'SUR', 1),
    ('TACNA', 'SUR', 1),
    ('AMAZONAS', 'ESTE', 1),
    ('LORETO', 'ESTE', 1),
    ('MADRE DE DIOS', 'ESTE', 1),
    ('SAN MARTIN', 'ESTE', 1),
    ('UCAYALI', 'ESTE', 1);

CREATE TABLE IF NOT EXISTS `kp_reportes_v16_test`.`asignaciones_departamentos_alias` (
    `ALIAS_NORM` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `DEPARTAMENTO` VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ALIAS_NORM`),
    KEY `idx_ada_departamento` (`DEPARTAMENTO`),
    CONSTRAINT `fk_ada_departamento`
        FOREIGN KEY (`DEPARTAMENTO`) REFERENCES `kp_reportes_v16_test`.`asignaciones_departamentos_zonas` (`DEPARTAMENTO`)
        ON UPDATE CASCADE ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO `kp_reportes_v16_test`.`asignaciones_departamentos_alias` (`ALIAS_NORM`, `DEPARTAMENTO`, `ACTIVO`)
SELECT `DEPARTAMENTO`, `DEPARTAMENTO`, 1
FROM `kp_reportes_v16_test`.`asignaciones_departamentos_zonas`;

INSERT IGNORE INTO `kp_reportes_v16_test`.`asignaciones_departamentos_alias` (`ALIAS_NORM`, `DEPARTAMENTO`, `ACTIVO`) VALUES
    ('CUZCO', 'CUSCO', 1),
    ('PROVINCIA CONSTITUCIONAL DEL CALLAO', 'CALLAO', 1),
    ('PROV. CONST. DEL CALLAO', 'CALLAO', 1),
    ('PROV CONST DEL CALLAO', 'CALLAO', 1),
    ('PROV. CONSTITUCIONAL DEL CALLAO', 'CALLAO', 1),
    ('EL CALLAO', 'CALLAO', 1),
    ('LIMA-CALLAO', 'LIMA', 1),
    ('LIMA - CALLAO', 'LIMA', 1),
    ('LIMA / CALLAO', 'LIMA', 1),
    ('LIMA METROPOLITANA', 'LIMA', 1),
    ('LIMA PROVINCIA', 'LIMA', 1),
    ('LIMA PROVINCIAS', 'LIMA', 1),
    ('REGION LIMA', 'LIMA', 1),
    ('AANCASH', 'ANCASH', 1),
    ('ANCAHS', 'ANCASH', 1),
    ('ANCAS', 'ANCASH', 1),
    ('LA LIBERTDA', 'LA LIBERTAD', 1),
    ('LALIBERTAD', 'LA LIBERTAD', 1),
    ('SAN MARTI', 'SAN MARTIN', 1),
    ('SANMARTIN', 'SAN MARTIN', 1),
    ('SAN MARTN', 'SAN MARTIN', 1),
    ('MADRE DE DIO', 'MADRE DE DIOS', 1),
    ('MADREDEDIOS', 'MADRE DE DIOS', 1),
    ('HUANCAVELIC', 'HUANCAVELICA', 1),
    ('HUANVELICA', 'HUANCAVELICA', 1),
    ('LAMBAYEQU', 'LAMBAYEQUE', 1),
    ('LAMBAQUE', 'LAMBAYEQUE', 1),
    ('AREQUIP', 'AREQUIPA', 1),
    ('AREQUIAP', 'AREQUIPA', 1),
    ('AYACUCH', 'AYACUCHO', 1),
    ('AYACUHO', 'AYACUCHO', 1),
    ('CAJAMARC', 'CAJAMARCA', 1),
    ('APURIMA', 'APURIMAC', 1),
    ('MOQUEGU', 'MOQUEGUA', 1),
    ('UCAYAL', 'UCAYALI', 1),
    ('AMAZONA', 'AMAZONAS', 1);

DROP PROCEDURE IF EXISTS `kp_reportes_v16_test`.`sp_refresh_departamento_zona`;

DELIMITER $$

CREATE PROCEDURE `kp_reportes_v16_test`.`sp_refresh_departamento_zona`(
    IN p_periodo INT,
    IN p_aplicar TINYINT
)
BEGIN
    DECLARE v_lock INT DEFAULT 0;
    DECLARE v_periodo_actual INT DEFAULT 0;
    DECLARE v_has_gold_dir INT DEFAULT 0;
    DECLARE v_total_filas BIGINT DEFAULT 0;
    DECLARE v_cambios BIGINT DEFAULT 0;
    DECLARE v_null_completados BIGINT DEFAULT 0;
    DECLARE v_sucios_corregidos BIGINT DEFAULT 0;
    DECLARE v_pasan_a_callao BIGINT DEFAULT 0;
    DECLARE v_zonas_vacias_corregidas BIGINT DEFAULT 0;
    DECLARE v_zonas_inconsistentes_corregidas BIGINT DEFAULT 0;
    DECLARE v_actualizados BIGINT DEFAULT 0;

    DECLARE v_clientes_antes BIGINT DEFAULT 0;
    DECLARE v_cuentas_antes BIGINT DEFAULT 0;
    DECLARE v_capital_antes DECIMAL(30,2) DEFAULT 0.00;
    DECLARE v_pagos_antes DECIMAL(30,2) DEFAULT 0.00;

    DECLARE v_clientes_despues BIGINT DEFAULT 0;
    DECLARE v_cuentas_despues BIGINT DEFAULT 0;
    DECLARE v_capital_despues DECIMAL(30,2) DEFAULT 0.00;
    DECLARE v_pagos_despues DECIMAL(30,2) DEFAULT 0.00;

    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        ROLLBACK;
        IF v_lock = 1 THEN
            DO RELEASE_LOCK('kp_reportes_asignaciones_carga');
        END IF;
        RESIGNAL;
    END;

    SET v_periodo_actual = COALESCE(
        NULLIF(CAST(@kp_reports_override_periodo_actual AS UNSIGNED), 0),
        CAST(DATE_FORMAT(DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 HOUR), '%Y%m') AS UNSIGNED)
    );

    IF p_periodo IS NULL THEN
        SET p_periodo = v_periodo_actual;
    END IF;

    IF p_periodo < 200001 OR p_periodo > 209912 OR (p_periodo MOD 100) < 1 OR (p_periodo MOD 100) > 12 THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Periodo YYYYMM invalido';
    END IF;

    IF p_periodo < v_periodo_actual THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Periodo historico bloqueado: no se permiten modificaciones';
    END IF;

    IF p_periodo <> v_periodo_actual THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Periodo no habilitado para esta version';
    END IF;

    IF p_aplicar IS NULL OR p_aplicar NOT IN (0, 1) THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Modo de ejecucion incorrecto';
    END IF;

    SELECT GET_LOCK('kp_reportes_asignaciones_carga', 0) INTO v_lock;
    IF COALESCE(v_lock, 0) <> 1 THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Existe otro proceso activo';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM asignaciones WHERE PERIODO = p_periodo LIMIT 1) THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Periodo activo no publicado en asignaciones';
    END IF;

    DROP TEMPORARY TABLE IF EXISTS
        dz_docs_periodo,
        dz_p1_gold,
        dz_p2_crm,
        dz_resuelto;

    CREATE TEMPORARY TABLE dz_docs_periodo ENGINE=InnoDB AS
    SELECT DISTINCT DOCUMENTO
    FROM asignaciones
    WHERE PERIODO = p_periodo
      AND DOCUMENTO IS NOT NULL
      AND TRIM(DOCUMENTO) <> '';

    ALTER TABLE dz_docs_periodo ADD PRIMARY KEY (DOCUMENTO);

    CREATE TEMPORARY TABLE dz_p1_gold (
        DOCUMENTO VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
        dpto_canon VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL,
        PRIMARY KEY (DOCUMENTO)
    ) ENGINE=InnoDB;

    SELECT COUNT(*) INTO v_has_gold_dir
    FROM information_schema.TABLES
    WHERE TABLE_SCHEMA = 'kp_gold'
      AND TABLE_NAME = 'search_direcciones';

    IF v_has_gold_dir > 0 THEN
        INSERT INTO dz_p1_gold (DOCUMENTO, dpto_canon)
        WITH ranked AS (
            SELECT
                (sd.documento COLLATE utf8mb4_unicode_ci) AS doc,
                COALESCE(
                    NULLIF(
                        UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(sd.departamento, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' ')),
                        ''
                    ),
                    CASE
                        WHEN UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(sd.provincia, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' ')) = 'CALLAO'
                        THEN 'CALLAO'
                        ELSE NULL
                    END
                ) AS raw_dpto,
                ROW_NUMBER() OVER (
                    PARTITION BY (sd.documento COLLATE utf8mb4_unicode_ci)
                    ORDER BY
                        (sd.procedencia_anio IS NULL),
                        sd.procedencia_anio DESC,
                        (sd.updated_at IS NULL),
                        sd.updated_at DESC,
                        sd.address_id DESC
                ) AS rn
            FROM `kp_gold`.`search_direcciones` sd
            INNER JOIN dz_docs_periodo dp
                ON dp.DOCUMENTO = (sd.documento COLLATE utf8mb4_unicode_ci)
        )
        SELECT
            r.doc,
            al.DEPARTAMENTO
        FROM ranked r
        INNER JOIN asignaciones_departamentos_alias al
            ON al.ACTIVO = 1
           AND al.ALIAS_NORM = r.raw_dpto
        INNER JOIN asignaciones_departamentos_zonas dz
            ON dz.ACTIVO = 1
           AND dz.DEPARTAMENTO = al.DEPARTAMENTO
        WHERE r.rn = 1
          AND r.raw_dpto IS NOT NULL
          AND r.raw_dpto <> 'NULL';
    END IF;

    CREATE TEMPORARY TABLE dz_p2_crm ENGINE=InnoDB AS
    SELECT
        cc.numdoc AS DOCUMENTO,
        MIN(al.DEPARTAMENTO) AS dpto_canon
    FROM `kp_crm_replica_v16_test`.`clientes_cuentas` cc
    INNER JOIN dz_docs_periodo dp
        ON dp.DOCUMENTO = cc.numdoc
    INNER JOIN asignaciones_departamentos_alias al
        ON al.ACTIVO = 1
       AND al.ALIAS_NORM = UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(cc.dpto, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' '))
    INNER JOIN asignaciones_departamentos_zonas dz
        ON dz.ACTIVO = 1
       AND dz.DEPARTAMENTO = al.DEPARTAMENTO
    WHERE cc.dpto IS NOT NULL
      AND UPPER(TRIM(cc.dpto)) NOT IN ('', 'NULL')
    GROUP BY cc.numdoc;

    ALTER TABLE dz_p2_crm ADD PRIMARY KEY (DOCUMENTO);

    CREATE TEMPORARY TABLE dz_resuelto ENGINE=InnoDB AS
    SELECT
        a.ID,
        a.DOCUMENTO,
        a.DEPARTAMENTO AS dpto_anterior,
        a.ZONA AS zona_anterior,
        COALESCE(p1.dpto_canon, p2.dpto_canon, al3.DEPARTAMENTO) AS dpto_nuevo,
        dz.ZONA AS zona_nueva,
        CASE
            WHEN a.DEPARTAMENTO IS NULL
              OR UPPER(TRIM(REPLACE(COALESCE(a.DEPARTAMENTO, ''), CONVERT(0xC2A0 USING utf8mb4), ' '))) IN ('', 'NULL')
            THEN 1 ELSE 0
        END AS era_dpto_vacio,
        CASE
            WHEN a.DEPARTAMENTO IS NOT NULL
             AND UPPER(TRIM(REPLACE(a.DEPARTAMENTO, CONVERT(0xC2A0 USING utf8mb4), ' '))) NOT IN ('', 'NULL')
             AND dz_cur.DEPARTAMENTO IS NULL
            THEN 1 ELSE 0
        END AS era_dpto_sucio,
        CASE
            WHEN a.ZONA IS NULL
              OR UPPER(TRIM(REPLACE(COALESCE(a.ZONA, ''), CONVERT(0xC2A0 USING utf8mb4), ' '))) IN ('', 'NULL')
            THEN 1 ELSE 0
        END AS era_zona_vacia
    FROM asignaciones a
    LEFT JOIN dz_p1_gold p1
        ON p1.DOCUMENTO = a.DOCUMENTO
    LEFT JOIN dz_p2_crm p2
        ON p2.DOCUMENTO = a.DOCUMENTO
    LEFT JOIN asignaciones_departamentos_alias al3
        ON al3.ACTIVO = 1
       AND al3.ALIAS_NORM = UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(a.DEPARTAMENTO, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' '))
    LEFT JOIN asignaciones_departamentos_zonas dz
        ON dz.ACTIVO = 1
       AND dz.DEPARTAMENTO = COALESCE(p1.dpto_canon, p2.dpto_canon, al3.DEPARTAMENTO)
    LEFT JOIN asignaciones_departamentos_zonas dz_cur
        ON dz_cur.ACTIVO = 1
       AND BINARY dz_cur.DEPARTAMENTO = BINARY a.DEPARTAMENTO
    WHERE a.PERIODO = p_periodo;

    ALTER TABLE dz_resuelto ADD PRIMARY KEY (ID);

    SELECT
        COUNT(*),
        COALESCE(SUM(NOT (dpto_anterior <=> dpto_nuevo) OR NOT (zona_anterior <=> zona_nueva)), 0),
        COALESCE(SUM(era_dpto_vacio = 1 AND dpto_nuevo IS NOT NULL), 0),
        COALESCE(SUM(era_dpto_sucio = 1 AND NOT (dpto_anterior <=> dpto_nuevo)), 0),
        COALESCE(SUM(dpto_nuevo = 'CALLAO' AND NOT (dpto_anterior <=> 'CALLAO')), 0),
        COALESCE(SUM(era_zona_vacia = 1 AND zona_nueva IS NOT NULL), 0),
        COALESCE(SUM(era_zona_vacia = 0 AND NOT (zona_anterior <=> zona_nueva)), 0)
    INTO
        v_total_filas,
        v_cambios,
        v_null_completados,
        v_sucios_corregidos,
        v_pasan_a_callao,
        v_zonas_vacias_corregidas,
        v_zonas_inconsistentes_corregidas
    FROM dz_resuelto;

    IF p_aplicar = 1 AND v_cambios > 0 THEN
        START TRANSACTION;

        SELECT
            COUNT(*),
            COALESCE(SUM(FLG_CUENTAS), 0),
            COALESCE(SUM(DEUDA_CAPITAL), 0),
            COALESCE(SUM(ACUM_PAGO), 0)
        INTO v_clientes_antes, v_cuentas_antes, v_capital_antes, v_pagos_antes
        FROM asignaciones
        WHERE PERIODO = p_periodo;

        UPDATE asignaciones a
        INNER JOIN dz_resuelto r ON r.ID = a.ID
        SET a.DEPARTAMENTO = r.dpto_nuevo,
            a.ZONA = r.zona_nueva
        WHERE a.PERIODO = p_periodo
          AND (NOT (a.DEPARTAMENTO <=> r.dpto_nuevo) OR NOT (a.ZONA <=> r.zona_nueva));

        SET v_actualizados = ROW_COUNT();
        IF v_actualizados <> v_cambios THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Cantidad actualizada incorrecta en DEPARTAMENTO/ZONA';
        END IF;

        SELECT
            COUNT(*),
            COALESCE(SUM(FLG_CUENTAS), 0),
            COALESCE(SUM(DEUDA_CAPITAL), 0),
            COALESCE(SUM(ACUM_PAGO), 0)
        INTO v_clientes_despues, v_cuentas_despues, v_capital_despues, v_pagos_despues
        FROM asignaciones
        WHERE PERIODO = p_periodo;

        IF v_clientes_antes <> v_clientes_despues
           OR v_cuentas_antes <> v_cuentas_despues
           OR v_capital_antes <> v_capital_despues
           OR v_pagos_antes <> v_pagos_despues THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'La cartera no conserva sus totales';
        END IF;

        COMMIT;
    END IF;

    SELECT
        p_periodo AS PERIODO,
        CASE WHEN p_aplicar = 0 THEN 'SIMULACION' ELSE 'APLICACION' END AS MODO,
        v_total_filas AS TOTAL_FILAS_PERIODO,
        v_cambios AS CAMBIOS_DETECTADOS,
        v_null_completados AS NULL_COMPLETADOS,
        v_sucios_corregidos AS SUCIOS_CORREGIDOS,
        v_pasan_a_callao AS PASAN_A_CALLAO,
        v_zonas_vacias_corregidas AS ZONAS_VACIAS_CORREGIDAS,
        v_zonas_inconsistentes_corregidas AS ZONAS_INCONSISTENTES_CORREGIDAS,
        v_actualizados AS ACTUALIZADOS,
        CASE
            WHEN p_aplicar = 0 THEN 'SIMULACION COMPLETADA'
            ELSE 'ACTUALIZACION COMPLETADA'
        END AS RESULTADO;

    DROP TEMPORARY TABLE IF EXISTS
        dz_docs_periodo,
        dz_p1_gold,
        dz_p2_crm,
        dz_resuelto;

    DO RELEASE_LOCK('kp_reportes_asignaciones_carga');
END$$

DELIMITER ;
