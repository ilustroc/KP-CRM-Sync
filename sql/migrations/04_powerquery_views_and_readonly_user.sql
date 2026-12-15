-- ============================================================================
-- KP INVEST - RUST-PROD-05 (VALIDACIÓN FINAL) | ARQUITECTURA POWER QUERY
-- Esquema objetivo: `kp_reportes` (MySQL 8.0)
--
-- Diseño sin columnas físicas dependientes del año ni del mes:
--   1. `asignaciones_cosechas_fechas`: FECHA_COMPRA por (ENTIDAD, COSECHA) (~29 filas).
--   2. `asignaciones_periodo_metadata`: encabezados dinámicos por PERIODO (incluye
--      `ANIOS_COMPLETOS_HASTA`, `TIENE_PARCIAL` y `ETIQUETA_ACUM_PARCIAL` nullable).
--   3. `asignaciones_pagos_anuales_pq`: acumulados anuales completos y parcial del año
--      de inicio de ventana en formato normalizado `(PERIODO, REPORTE_ID, ANIO)` —
--      nunca mezcla años distintos ni requiere alterar tablas cada año (2026..2028+).
--   4. `asignaciones_pagos_resumen_pq`: resumen por PK `(PERIODO, REPORTE_ID)` con
--      `ACUM_ANIOS_COMPLETOS`, `ACUM_PARCIAL_VENTANA`, `PAG_M6..PAG_M1`, `ACUM_PAGO`.
--   5. `asignaciones_gestiones_mensuales`: fuente mensual normalizada por `(PERIODO, REPORTE_ID)`
--      para `MEJOR_REACCION`, `ULTIMA_GESTION` y `MEJOR_GESTION_MES_ANT` real del mes anterior.
--   6. `asignaciones_metas_recalc_pendientes`: cola duradera de grupos de metas pendientes
--      para recuperación ante interrupciones tras reasignaciones entre canales.
--   7. Vistas `SQL SECURITY INVOKER`: `vw_asignaciones_powerquery`,
--      `vw_asignaciones_powerquery_vigente`, `vw_asignaciones_pagos_anuales_pq`,
--      `vw_asignaciones_powerquery_metadata`.
-- ============================================================================

USE `kp_reportes`;

-- Índice compuesto (PERIODO, ID) en `asignaciones` para barrido secuencial por periodo
SET @has_idx_periodo_id := (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'asignaciones'
      AND INDEX_NAME = 'idx_asig_periodo_id'
);
SET @sql_idx_periodo_id := IF(
    @has_idx_periodo_id = 0,
    'ALTER TABLE `asignaciones` ADD KEY `idx_asig_periodo_id` (`PERIODO`, `ID`)',
    'SELECT 1'
);
PREPARE stmt_idx_pq FROM @sql_idx_periodo_id;
EXECUTE stmt_idx_pq;
DEALLOCATE PREPARE stmt_idx_pq;

-- 1. Catálogo ligero de FECHA_COMPRA por (ENTIDAD, COSECHA) desde `clientes_cuentas.fecha_compra`
CREATE TABLE IF NOT EXISTS `asignaciones_cosechas_fechas` (
    `ENTIDAD` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `FECHA_COMPRA` DATE NOT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ENTIDAD`, `COSECHA`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Metadatos dinámicos por periodo (1 fila por YYYYMM)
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

-- 3. Acumulados anuales completos y parcial normalizados (sin columnas físicas fijas 2019..2025)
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

-- 4. Resumen pre-consolidado de pagos por PK `(PERIODO, REPORTE_ID)` para Power Query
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

-- 5. Fuente mensual normalizada de gestiones (MEJOR_REACCION, ULTIMA_GESTION, MEJOR_GESTION_MES_ANT)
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

-- 6. Cola duradera de recálculo incremental de metas (recuperación ante interrupciones)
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

-- 7. Vista principal de consumo para Power Query (TODOS los canales y TODOS los periodos).
--    - Resuelve `FECHA_COMPRA` vía PK `eq_ref` (`asignaciones_cosechas_fechas`).
--    - Resuelve gestiones dinámicas del mes anterior vía PK `eq_ref` (`asignaciones_gestiones_mensuales`),
--      sin reutilizar `MEJOR_GESTION_NOVIEMBRE` para otros periodos.
--    - Resuelve ventana móvil de 6 meses + acumulados vía PK `eq_ref` (`asignaciones_pagos_resumen_pq`),
--      sin recurrir indiscriminadamente a columnas físicas de meses fijos.
CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_powerquery` AS
SELECT
    `a`.`PERIODO` AS `PERIODO`,
    `a`.`ID` AS `ID`,
    -- 35 columnas comerciales base en orden oficial
    `a`.`CADENA` AS `CADENA`,
    `cf`.`FECHA_COMPRA` AS `FECHA_COMPRA`,
    `a`.`DOCUMENTO` AS `NRO_DOC_TIT`,
    `a`.`TITULAR` AS `TITULAR`,
    COALESCE(`a`.`FLG_CLIENTES`, 1) AS `SIG_CLIT.`,
    COALESCE(`a`.`FLG_CUENTAS`, 1) AS `CANT._CTAS.`,
    `a`.`TIPO_MONTO` AS `TIPO_MONTO`,
    `a`.`ANIO_CASTIGO` AS `AÑO_CAST.`,
    `a`.`DEPARTAMENTO` AS `DPTO.`,
    `a`.`ZONA` AS `ZONA`,
    `a`.`R_KAPITAL` AS `R_KAPITAL`,
    `a`.`EDAD` AS `EDAD`,
    `a`.`SEXO` AS `SEXO`,
    `a`.`ESTADO_CIVIL` AS `ESTADO CIVIL`,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS `SEGMENTO`,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS `SUBSEGMENTO`,
    COALESCE(NULLIF(TRIM(`a`.`MC`), ''), 'SG') AS `MC`,
    COALESCE(NULLIF(TRIM(`a`.`SITUACION`), ''), 'SIN GESTION') AS `SITUACION`,
    COALESCE(NULLIF(TRIM(`gm`.`MEJOR_REACCION`), ''), NULLIF(TRIM(`a`.`MEJOR_REACCION`), ''), 'SIN GESTION') AS `MEJOR REACCION`,
    COALESCE(NULLIF(TRIM(`gm`.`ULTIMA_GESTION`), ''), NULLIF(TRIM(`a`.`ULTIMA_GESTION`), ''), 'SIN GESTION') AS `ULTIMA GESTION`,
    COALESCE(NULLIF(TRIM(`gm`.`MEJOR_GESTION_MES_ANT`), ''), 'SIN GESTION') AS `MEJOR_GESTION_MES_ANT`,
    `a`.`CEL1` AS `CEL1`,
    `a`.`CEL2` AS `CEL2`,
    `a`.`CEL3` AS `CEL3`,
    `a`.`ORIGEN` AS `ORIGEN`,
    `a`.`ENTIDAD` AS `ENTIDAD`,
    `a`.`COSECHA` AS `COSECHA`,
    `a`.`CANAL` AS `CANAL`,
    `a`.`T_CANAL` AS `T_CANAL`,
    `a`.`GESTOR_ASIGNADO` AS `GESTOR_ASIGNADO`,
    COALESCE(NULLIF(TRIM(`a`.`NUEVO_GESTOR`), ''), `a`.`GESTOR_ASIGNADO`) AS `NUEVO_GESTOR`,
    COALESCE(`a`.`META`, 0.00) AS `META`,
    COALESCE(`a`.`DEUDA_CAPITAL`, 0.00) AS `CAPITAL`,
    COALESCE(`a`.`INTERES`, 0.00) AS `INTERES`,
    COALESCE(`a`.`DEUDA_TOTAL`, 0.00) AS `DEUDA_TOTAL`,
    -- Resumen dinámico de pagos (los acumulados anuales detallados se pivotan desde `vw_asignaciones_pagos_anuales_pq`)
    COALESCE(`pq`.`ACUM_ANIOS_COMPLETOS`, 0.00) AS `ACUM_ANIOS_COMPLETOS`,
    COALESCE(`pq`.`ACUM_PARCIAL_VENTANA`, 0.00) AS `ACUM_PARCIAL_VENTANA`,
    COALESCE(`pq`.`PAG_M6`, 0.00) AS `PAG_M6`,
    COALESCE(`pq`.`PAG_M5`, 0.00) AS `PAG_M5`,
    COALESCE(`pq`.`PAG_M4`, 0.00) AS `PAG_M4`,
    COALESCE(`pq`.`PAG_M3`, 0.00) AS `PAG_M3`,
    COALESCE(`pq`.`PAG_M2`, 0.00) AS `PAG_M2`,
    COALESCE(`pq`.`PAG_M1`, 0.00) AS `PAG_M1`,
    COALESCE(`pq`.`ACUM_PAGO`, `a`.`ACUM_PAGO`, 0.00) AS `ACUM_PAGO`,
    COALESCE(NULLIF(TRIM(`a`.`ESTADO_PAGO`), ''), 'SINPAGOS') AS `ESTADO_PAGO`
FROM `asignaciones` `a`
LEFT JOIN `asignaciones_cosechas_fechas` `cf`
    ON `cf`.`ENTIDAD` = COALESCE(`a`.`ENTIDAD`, '')
   AND `cf`.`COSECHA` = COALESCE(`a`.`COSECHA`, '')
LEFT JOIN `asignaciones_gestiones_mensuales` `gm`
    ON `gm`.`PERIODO` = `a`.`PERIODO`
   AND `gm`.`REPORTE_ID` = `a`.`ID`
LEFT JOIN `asignaciones_pagos_resumen_pq` `pq`
    ON `pq`.`PERIODO` = `a`.`PERIODO`
   AND `pq`.`REPORTE_ID` = `a`.`ID`;

-- 8. Vista de conveniencia para el periodo activo vigente (America/Lima)
CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_powerquery_vigente` AS
SELECT `v`.*
FROM `vw_asignaciones_powerquery` `v`
WHERE `v`.`PERIODO` = CAST(DATE_FORMAT(DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 HOUR), '%Y%m') AS UNSIGNED);

-- 9. Vista normalizada de acumulados anuales completos + parcial para pivot dinámico en Power Query
CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_pagos_anuales_pq` AS
SELECT
    `PERIODO`,
    `REPORTE_ID`,
    `ANIO`,
    `ETIQUETA`,
    `ES_PARCIAL`,
    `MONTO`
FROM `asignaciones_pagos_anuales_pq`;

-- 10. Vista de metadatos dinámicos por periodo para Power Query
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

-- ============================================================================
-- PLANTILLA DE SEGURIDAD (EJECUTAR SOLO PREVIA AUTORIZACIÓN OPERATIVA)
-- Cuenta de solo lectura para Power Query vía túnel SSH (127.0.0.1) o VPN privada.
-- NO utilizar root. NO abrir el puerto 3306 al público.
-- ============================================================================
-- CREATE USER IF NOT EXISTS 'kp_powerquery_ro'@'127.0.0.1'
--     IDENTIFIED BY '<STRONG_RANDOM_PASSWORD>';
-- REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`vw_asignaciones_powerquery` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`vw_asignaciones_powerquery_vigente` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`vw_asignaciones_pagos_anuales_pq` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`vw_asignaciones_powerquery_metadata` TO 'kp_powerquery_ro'@'127.0.0.1';
-- -- Tablas base requeridas por SQL SECURITY INVOKER (estrictamente SELECT):
-- GRANT SELECT ON `kp_reportes`.`asignaciones` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_cosechas_fechas` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_gestiones_mensuales` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_pagos_anuales_pq` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_pagos_resumen_pq` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_periodo_metadata` TO 'kp_powerquery_ro'@'127.0.0.1';
-- FLUSH PRIVILEGES;
