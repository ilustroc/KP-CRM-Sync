-- ============================================================================
-- KP INVEST - ASIGNACIONES V2: Migración no destructiva de tablas y vistas
-- Esquema objetivo: esquema activo (e.g. `kp_reportes` en VPS)
--
-- Garantías:
--   - NO elimina columnas históricas mensuales existentes en `asignaciones`.
--   - NO modifica periodos históricos (noviembre ni anteriores).
--   - NO crea respaldos adicionales de `asignaciones`.
--   - Corrige `vw_data_operativa_kp` para exponer `SITUACION` real (no NULL constante).
--   - Elimina filtros de periodo fijo y columnas mensuales hardcodeadas en vistas.
-- ============================================================================

SET @rep_db := DATABASE();

-- 1. Columnas aditivas e idempotentes sobre `asignaciones` (sin alterar columnas históricas)
DELIMITER $$
DROP PROCEDURE IF EXISTS `sp_kp_tmp_add_col_if_missing`$$
CREATE PROCEDURE `sp_kp_tmp_add_col_if_missing`(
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

CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'META', 'DECIMAL(18,2) NOT NULL DEFAULT 0.00');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'SEGMENTO', 'VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'SUBSEGMENTO', 'VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'SITUACION', 'VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'MC', 'VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'CANAL', 'VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT ''ASESOR''');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'ACUM_PAGO_6M', 'DECIMAL(18,2) NOT NULL DEFAULT 0.00');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'ACUM_PAGO_PARCIAL', 'DECIMAL(18,2) NOT NULL DEFAULT 0.00');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'FECHA_ULTIMO_PAGO', 'DATE NULL DEFAULT NULL');
CALL `sp_kp_tmp_add_col_if_missing`('asignaciones', 'ESTADO_PAGO', 'VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT ''SIN PAGOS''');

DROP PROCEDURE IF EXISTS `sp_kp_tmp_add_col_if_missing`;

-- 2. Tablas normalizadas de Asignaciones V2
CREATE TABLE IF NOT EXISTS `asignaciones_cuentas_apertura` (
    `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `periodo` INT NOT NULL,
    `reporte_id` BIGINT UNSIGNED NOT NULL,
    `cliente_cuenta_id` BIGINT UNSIGNED NOT NULL,
    `documento` VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `operacion` VARCHAR(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    `entidad` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    `cosecha` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    `deuda_capital` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `deuda_total` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `gestor_apertura` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'SIN ASIGNAR',
    `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uq_asig_apertura_per_cc` (`periodo`, `cliente_cuenta_id`),
    KEY `idx_asig_apertura_per_rep` (`periodo`, `reporte_id`),
    KEY `idx_asig_apertura_doc_op` (`documento`, `operacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_pagos_historicos` (
    `periodo_asignacion` INT NOT NULL,
    `reporte_id` BIGINT UNSIGNED NOT NULL,
    `periodo_pago` INT NOT NULL,
    `anio_pago` SMALLINT UNSIGNED NOT NULL,
    `monto_pagado` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `cantidad_pagos` INT UNSIGNED NOT NULL DEFAULT 0,
    `ultima_fecha_pago` DATE NULL DEFAULT NULL,
    `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`periodo_asignacion`, `reporte_id`, `periodo_pago`),
    KEY `idx_aph_per_anio` (`periodo_asignacion`, `anio_pago`),
    KEY `idx_aph_rep` (`reporte_id`, `periodo_pago`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_metas_objetivos` (
    `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `periodo` INT NOT NULL,
    `canal` ENUM('ASESOR','EMPRESA') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `gestor` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `cosecha` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    `meta_objetivo` DECIMAL(18,2) NOT NULL,
    `activo` TINYINT(1) NOT NULL DEFAULT 1,
    `confirmado` TINYINT(1) NOT NULL DEFAULT 1,
    `observacion` VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uq_amo_periodo_canal_gestor_cos` (`periodo`, `canal`, `gestor`, `cosecha`),
    KEY `idx_amo_periodo_activo` (`periodo`, `activo`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_metas` (
    `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `periodo` INT NOT NULL,
    `reporte_id` BIGINT UNSIGNED NOT NULL,
    `canal` ENUM('ASESOR','EMPRESA') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `gestor` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `cosecha` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
    `capital_cliente` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `capital_total_grupo` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `meta_grupo` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `meta_asignada` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `es_meta_cero` TINYINT(1) NOT NULL DEFAULT 0,
    `motivo_meta_cero` VARCHAR(60) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL DEFAULT NULL,
    `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uq_am_periodo_reporte` (`periodo`, `reporte_id`),
    KEY `idx_am_periodo_grupo` (`periodo`, `canal`, `gestor`, `cosecha`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignaciones_catalogo_mc` (
    `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `situacion` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `mc` ENUM('CD+','CD-','CI','NC','SG') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `activo` TINYINT(1) NOT NULL DEFAULT 1,
    `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uq_catalogo_mc_situacion` (`situacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. Vistas productivas sin periodos fijos ni columnas mensuales hardcodeadas
CREATE OR REPLACE VIEW `vw_asignaciones_actualizadas` AS
SELECT
    a.`ID`,
    a.`PERIODO`,
    a.`DOCUMENTO`,
    a.`ENTIDAD`,
    a.`COSECHA`,
    a.`CANAL`,
    a.`GESTOR_ASIGNADO`,
    a.`NUEVO_GESTOR`,
    COALESCE(NULLIF(TRIM(a.`NUEVO_GESTOR`), ''), a.`GESTOR_ASIGNADO`) AS `GESTOR_VIGENTE`,
    a.`FLG_CUENTAS`,
    a.`DEUDA_CAPITAL`,
    a.`META`,
    a.`ACUM_PAGO`,
    a.`ACUM_PAGO_6M`,
    a.`ACUM_PAGO_PARCIAL`,
    a.`FECHA_ULTIMO_PAGO`,
    a.`ESTADO_PAGO`,
    a.`SEGMENTO`,
    a.`SUBSEGMENTO`,
    a.`SITUACION`,
    COALESCE(a.`MC`, cat.`mc`) AS `MC`
FROM `asignaciones` a
LEFT JOIN `asignaciones_catalogo_mc` cat
    ON cat.`situacion` = a.`SITUACION`
   AND cat.`activo` = 1;

CREATE OR REPLACE VIEW `vw_asignaciones_control_actualizacion` AS
SELECT
    a.`PERIODO`,
    COUNT(*) AS `TOTAL_REGISTROS`,
    COUNT(DISTINCT a.`DOCUMENTO`) AS `DOCUMENTOS_UNICOS`,
    COALESCE(SUM(a.`FLG_CUENTAS`), 0) AS `TOTAL_CUENTAS`,
    COALESCE(SUM(a.`DEUDA_CAPITAL`), 0.00) AS `CAPITAL_TOTAL`,
    COALESCE(SUM(a.`META`), 0.00) AS `META_TOTAL`,
    SUM(CASE WHEN a.`META` = 0.00 THEN 1 ELSE 0 END) AS `REGISTROS_META_CERO`,
    SUM(CASE WHEN a.`NUEVO_GESTOR` IS NOT NULL AND TRIM(a.`NUEVO_GESTOR`) <> '' AND a.`NUEVO_GESTOR` <> a.`GESTOR_ASIGNADO` THEN 1 ELSE 0 END) AS `GESTORES_ACTUALIZADOS`,
    COALESCE(SUM(a.`ACUM_PAGO`), 0.00) AS `PAGOS_ACUMULADOS`,
    (
        SELECT MAX(l.`fecha_cambio`)
        FROM `asignaciones_log_gestores` l
        WHERE l.`periodo` = a.`PERIODO`
    ) AS `ULTIMA_ACTUALIZACION_GESTOR`
FROM `asignaciones` a
GROUP BY a.`PERIODO`;

CREATE OR REPLACE VIEW `vw_data_operativa_kp` AS
SELECT
    a.`ID`,
    a.`PERIODO`,
    a.`DOCUMENTO`,
    a.`ENTIDAD`,
    a.`COSECHA`,
    a.`CANAL`,
    a.`GESTOR_ASIGNADO`,
    a.`NUEVO_GESTOR`,
    COALESCE(NULLIF(TRIM(a.`NUEVO_GESTOR`), ''), a.`GESTOR_ASIGNADO`) AS `GESTOR_VIGENTE`,
    a.`FLG_CUENTAS`,
    a.`DEUDA_CAPITAL`,
    a.`META`,
    a.`SEGMENTO`,
    a.`SUBSEGMENTO`,
    a.`SITUACION`,
    COALESCE(a.`MC`, cat.`mc`) AS `MC`,
    a.`ACUM_PAGO`,
    a.`ACUM_PAGO_6M`,
    a.`ACUM_PAGO_PARCIAL`,
    a.`FECHA_ULTIMO_PAGO`,
    a.`ESTADO_PAGO`,
    COALESCE(ph.`anios_con_pago`, 0) AS `ANIOS_CON_PAGO`,
    COALESCE(ph.`meses_con_pago`, 0) AS `MESES_CON_PAGO`
FROM `asignaciones` a
LEFT JOIN `asignaciones_catalogo_mc` cat
    ON cat.`situacion` = a.`SITUACION`
   AND cat.`activo` = 1
LEFT JOIN (
    SELECT
        `periodo_asignacion`,
        `reporte_id`,
        COUNT(DISTINCT `anio_pago`) AS `anios_con_pago`,
        COUNT(*) AS `meses_con_pago`
    FROM `asignaciones_pagos_historicos`
    GROUP BY `periodo_asignacion`, `reporte_id`
) ph
    ON ph.`periodo_asignacion` = a.`PERIODO`
   AND ph.`reporte_id` = a.`ID`;
