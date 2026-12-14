-- ============================================================================
-- KP INVEST - RUST-PROD-05 | ARQUITECTURA DE CONSUMO POWER QUERY (SOLO LECTURA)
-- Esquema objetivo: `kp_reportes` (MySQL 8.0)
--
-- Objetivo:
--   1. Pre-consolidar métricas de pagos dinámicos y FECHA_COMPRA por cosecha
--      en tablas ligeras indexadas por PK (sin duplicar la cartera ni agregar
--      columnas físicas mensuales a `asignaciones`).
--   2. Exponer `vw_asignaciones_powerquery` (todos los canales y periodos) con
--      las 51 columnas comerciales exactas + (PERIODO, ID) para filtrado,
--      operando con `eq_ref` por PK (cero `Using temporary`, cero `Using filesort`).
--   3. Exponer `vw_asignaciones_powerquery_vigente` (periodo activo America/Lima)
--      y `vw_asignaciones_powerquery_metadata` para renombrado automático de
--      encabezados comerciales en Power Query (diciembre 2026, enero 2027, etc.).
--   4. Documentar los permisos mínimos de la cuenta de solo lectura para Power Query.
-- ============================================================================

USE `kp_reportes`;

-- Índice compuesto (PERIODO, ID) en `asignaciones` para barrido secuencial por periodo
-- sin filesort ni escaneo de periodos históricos (idempotente).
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

-- 1. Catálogo ligero de FECHA_COMPRA por (ENTIDAD, COSECHA) resuelto dinámicamente
--    desde `kp_crm_replica.clientes_cuentas.fecha_compra` (~29 filas).
CREATE TABLE IF NOT EXISTS `asignaciones_cosechas_fechas` (
    `ENTIDAD` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `COSECHA` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `FECHA_COMPRA` DATE NOT NULL,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ENTIDAD`, `COSECHA`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Metadatos dinámicos por periodo (1 fila por YYYYMM) para renombrado automático
--    de encabezados en Power Query sin romper consultas al cambiar de mes o año.
CREATE TABLE IF NOT EXISTS `asignaciones_periodo_metadata` (
    `PERIODO` INT UNSIGNED NOT NULL,
    `ETIQUETA_MEJOR_GESTION_MES_ANT` VARCHAR(48) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ETIQUETA_ACUM_PARCIAL` VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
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

-- 3. Resumen pre-consolidado de pagos históricos por (PERIODO, REPORTE_ID) para Power Query.
--    Poblado atómicamente por `AsignacionesV2Generator::run` a partir de `asignaciones_pagos_historicos`.
--    Evita GROUP BY y tablas temporales sobre 238,712+ filas en cada actualización de Power Query.
CREATE TABLE IF NOT EXISTS `asignaciones_pagos_resumen_pq` (
    `PERIODO` INT UNSIGNED NOT NULL,
    `REPORTE_ID` BIGINT UNSIGNED NOT NULL,
    `ACUM_2019` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_2020` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_2021` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_2022` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_2023` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_2024` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
    `ACUM_2025` DECIMAL(18,2) NOT NULL DEFAULT 0.00,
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

-- 4. Vista principal de consumo para Power Query (TODOS los canales: KP INVEST, OUT, JUDICIAL).
--    Expone PERIODO e ID para filtrado/relaciones + las 51 columnas comerciales en el orden oficial.
--    `SQL SECURITY INVOKER` garantiza el principio de mínimo privilegio.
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
    COALESCE(NULLIF(TRIM(`a`.`MEJOR_REACCION`), ''), 'SIN GESTION') AS `MEJOR REACCION`,
    COALESCE(NULLIF(TRIM(`a`.`ULTIMA_GESTION`), ''), 'SIN GESTION') AS `ULTIMA GESTION`,
    COALESCE(NULLIF(TRIM(`a`.`MEJOR_GESTION_NOVIEMBRE`), ''), 'SIN GESTION') AS `MEJOR_GESTION_MES_ANT`,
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
    -- 14 columnas de historial de pagos (nombres técnicos estables para Power Query)
    COALESCE(`pq`.`ACUM_2019`, `a`.`ACUM_2019`, 0.00) AS `ACUM_2019`,
    COALESCE(`pq`.`ACUM_2020`, `a`.`ACUM_2020`, 0.00) AS `ACUM_2020`,
    COALESCE(`pq`.`ACUM_2021`, `a`.`ACUM_2021`, 0.00) AS `ACUM_2021`,
    COALESCE(`pq`.`ACUM_2022`, `a`.`ACUM_2022`, 0.00) AS `ACUM_2022`,
    COALESCE(`pq`.`ACUM_2023`, `a`.`ACUM_2023`, 0.00) AS `ACUM_2023`,
    COALESCE(`pq`.`ACUM_2024`, `a`.`ACUM_2024`, 0.00) AS `ACUM_2024`,
    COALESCE(`pq`.`ACUM_2025`, `a`.`ACUM_2025`, 0.00) AS `ACUM_2025`,
    COALESCE(
        `pq`.`ACUM_PARCIAL_VENTANA`,
        COALESCE(`a`.`PAG_ENE26`, 0.00) + COALESCE(`a`.`PAG_FEB26`, 0.00) + COALESCE(`a`.`PAG_MAR26`, 0.00) + COALESCE(`a`.`PAG_ABR26`, 0.00) + COALESCE(`a`.`PAG_MAY26`, 0.00),
        0.00
    ) AS `ACUM_PARCIAL_VENTANA`,
    COALESCE(`pq`.`PAG_M6`, `a`.`PAG_JUN26`, 0.00) AS `PAG_M6`,
    COALESCE(`pq`.`PAG_M5`, `a`.`PAG_JUL26`, 0.00) AS `PAG_M5`,
    COALESCE(`pq`.`PAG_M4`, `a`.`PAG_AGO26`, 0.00) AS `PAG_M4`,
    COALESCE(`pq`.`PAG_M3`, `a`.`PAG_SET26`, 0.00) AS `PAG_M3`,
    COALESCE(`pq`.`PAG_M2`, `a`.`PAG_OCT26`, 0.00) AS `PAG_M2`,
    COALESCE(`pq`.`PAG_M1`, `a`.`PAG_NOV26`, 0.00) AS `PAG_M1`,
    -- 2 columnas finales de cierre de pagos (total: 51 columnas comerciales)
    COALESCE(`pq`.`ACUM_PAGO`, `a`.`ACUM_PAGO`, 0.00) AS `ACUM_PAGO`,
    COALESCE(NULLIF(TRIM(`a`.`ESTADO_PAGO`), ''), 'SINPAGOS') AS `ESTADO_PAGO`
FROM `asignaciones` `a`
LEFT JOIN `asignaciones_cosechas_fechas` `cf`
    ON `cf`.`ENTIDAD` = COALESCE(`a`.`ENTIDAD`, '')
   AND `cf`.`COSECHA` = COALESCE(`a`.`COSECHA`, '')
LEFT JOIN `asignaciones_pagos_resumen_pq` `pq`
    ON `pq`.`PERIODO` = `a`.`PERIODO`
   AND `pq`.`REPORTE_ID` = `a`.`ID`;

-- 5. Vista de conveniencia para el periodo activo vigente (America/Lima)
CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_powerquery_vigente` AS
SELECT `v`.*
FROM `vw_asignaciones_powerquery` `v`
WHERE `v`.`PERIODO` = CAST(DATE_FORMAT(DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 HOUR), '%Y%m') AS UNSIGNED);

-- 6. Vista de metadatos dinámicos para renombrado automático de encabezados en Power Query
CREATE OR REPLACE SQL SECURITY INVOKER VIEW `vw_asignaciones_powerquery_metadata` AS
SELECT
    `PERIODO`,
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
-- GRANT SELECT ON `kp_reportes`.`vw_asignaciones_powerquery_metadata` TO 'kp_powerquery_ro'@'127.0.0.1';
-- -- Tablas base requeridas por SQL SECURITY INVOKER (estrictamente SELECT):
-- GRANT SELECT ON `kp_reportes`.`asignaciones` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_cosechas_fechas` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_pagos_resumen_pq` TO 'kp_powerquery_ro'@'127.0.0.1';
-- GRANT SELECT ON `kp_reportes`.`asignaciones_periodo_metadata` TO 'kp_powerquery_ro'@'127.0.0.1';
-- FLUSH PRIVILEGES;
