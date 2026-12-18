-- ============================================================================
-- KP INVEST - RUST-PROD-03 | ASIGNACIONES V2 DEFINITIVA
-- Migración aditiva, idempotente y 100% compatible con estructuras productivas
-- Esquema objetivo: esquema activo (e.g. `kp_reportes` en VPS)
--
-- GARANTÍAS DE COMPATIBILIDAD PRODUCTIVA:
--   1. NO altera ni elimina columnas existentes en `asignaciones`,
--      `asignaciones_cuentas_apertura` (PK: periodo, cuenta_id),
--      `asignaciones_pagos_historicos` (PK: PERIODO, REPORTE_ID, PERIODO_PAGO),
--      `asignaciones_metas`, `asignaciones_metas_objetivos` ni
--      `asignaciones_catalogo_mc` (PK: SITUACION).
--   2. NO ejecuta DELETE sobre `asignaciones_metas` (configuraciones comerciales).
--   3. NO sobreescribe ni simplifica las vistas productivas
--      `vw_asignaciones_actualizadas`, `vw_asignaciones_control_actualizacion`
--      ni `vw_data_operativa_kp` (ver `03_rust_prod_03_views_patch_template.sql`
--      previa captura de SHOW CREATE VIEW en VPS).
--   4. NO modifica periodos históricos (noviembre 2026 ni anteriores).
--   5. NO crea tablas de respaldo adicionales de `asignaciones`.
-- ============================================================================

-- 1. Tabla canónica de reglas de metas compartidas por PERIODO + T_CANAL + COSECHA
--    Usa columna generada STORED `COSECHA_KEY` para garantizar unicidad real en MySQL
--    incluso cuando `COSECHA IS NULL` (KP INVEST y JUDICIAL).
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

-- 2. Registro de asesores internos elegibles (KP INVEST) y empresas externas elegibles (OUT)
--    Evita repetir S/ 36,000 por cada asesor y evita duplicar las 29 cosechas por cada empresa.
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

-- 3. Tabla independiente de distribución individual de metas (reemplaza el uso indebido de `asignaciones_metas`)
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

-- 4. Vinculación auditable PERIODO + PAGO_ID + REPORTE_ID (unicidad estricta por PERIODO + PAGO_ID)
--    Diferencia VINCULADO, AMBIGUO, SIN_CORRESPONDENCIA y CARTERA_EXCLUIDA.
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

-- 5. Registro de tipificaciones desconocidas detectadas al evaluar MC (sin inventar reglas)
CREATE TABLE IF NOT EXISTS `asignaciones_tipificaciones_desconocidas` (
    `PERIODO` INT NOT NULL,
    `TIPIFICACION` VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `OCURRENCIAS` INT UNSIGNED NOT NULL DEFAULT 1,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`PERIODO`, `TIPIFICACION`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 6. Migración idempotente de las 29 configuraciones existentes de ESCALL en `asignaciones_metas`
--    hacia `asignaciones_metas_reglas` (sin ejecutar DELETE sobre `asignaciones_metas` y
--    usando INSERT IGNORE para jamás sobrescribir metas modificadas posteriormente).
INSERT IGNORE INTO `asignaciones_metas_reglas` (`PERIODO`, `T_CANAL`, `COSECHA`, `ALCANCE`, `META`, `ACTIVO`)
SELECT
    m.`PERIODO`,
    'OUT' AS `T_CANAL`,
    TRIM(m.`COSECHA`) AS `COSECHA`,
    'POR_EMPRESA_COSECHA' AS `ALCANCE`,
    m.`META`,
    m.`ACTIVO`
FROM `asignaciones_metas` m
WHERE m.`PERIODO` = 202612
  AND UPPER(TRIM(m.`T_CANAL`)) = 'OUT'
  AND UPPER(TRIM(m.`GESTOR`)) = 'ESCALL'
  AND m.`COSECHA` IS NOT NULL
  AND TRIM(m.`COSECHA`) <> ''
  AND m.`ACTIVO` = 1;

-- 7. Semilla oficial verificada de las 31 configuraciones comerciales para 202612
--    (KP INVEST = 36000.00, JUDICIAL = 0.00, 29 cosechas OUT = 146678.00 por empresa).
--    Usa INSERT IGNORE para garantizar que modificaciones comerciales posteriores en MySQL
--    NUNCA se sobrescriban al reejecutar la migración.
INSERT IGNORE INTO `asignaciones_metas_reglas` (`PERIODO`, `T_CANAL`, `COSECHA`, `ALCANCE`, `META`, `ACTIVO`) VALUES
    (202612, 'KP INVEST', NULL, 'POR_ASESOR', 36000.00, 1),
    (202612, 'JUDICIAL', NULL, 'TODO_CANAL', 0.00, 1),
    (202612, 'OUT', 'BBVA1', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'BBVA2', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'BBVA3', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'BBVA4', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'BBVA5', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'BBVA6', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'BBVA7', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'BBVA8', 'POR_EMPRESA_COSECHA', 0.00, 1),
    (202612, 'OUT', 'CAJAAQP1', 'POR_EMPRESA_COSECHA', 2000.00, 1),
    (202612, 'OUT', 'CAJAAQP2', 'POR_EMPRESA_COSECHA', 2667.00, 1),
    (202612, 'OUT', 'CAJAAQP3', 'POR_EMPRESA_COSECHA', 2667.00, 1),
    (202612, 'OUT', 'CAJAAQP4', 'POR_EMPRESA_COSECHA', 5334.00, 1),
    (202612, 'OUT', 'CAJAAQP5', 'POR_EMPRESA_COSECHA', 4667.00, 1),
    (202612, 'OUT', 'CONFIANZA', 'POR_EMPRESA_COSECHA', 3334.00, 1),
    (202612, 'OUT', 'CONFIANZA_2', 'POR_EMPRESA_COSECHA', 3334.00, 1),
    (202612, 'OUT', 'CONFIANZA_3', 'POR_EMPRESA_COSECHA', 6000.00, 1),
    (202612, 'OUT', 'CONFIANZA_4', 'POR_EMPRESA_COSECHA', 6001.00, 1),
    (202612, 'OUT', 'CONFIANZA_5', 'POR_EMPRESA_COSECHA', 6000.00, 1),
    (202612, 'OUT', 'CONFIANZA_6', 'POR_EMPRESA_COSECHA', 7334.00, 1),
    (202612, 'OUT', 'CONFIANZA_7', 'POR_EMPRESA_COSECHA', 7334.00, 1),
    (202612, 'OUT', 'CONFIANZA_8', 'POR_EMPRESA_COSECHA', 7334.00, 1),
    (202612, 'OUT', 'CONFIANZA_9', 'POR_EMPRESA_COSECHA', 7334.00, 1),
    (202612, 'OUT', 'CONFIANZA_10', 'POR_EMPRESA_COSECHA', 11334.00, 1),
    (202612, 'OUT', 'CONFIANZA_11', 'POR_EMPRESA_COSECHA', 11334.00, 1),
    (202612, 'OUT', 'CONFIANZA_12', 'POR_EMPRESA_COSECHA', 11334.00, 1),
    (202612, 'OUT', 'COMPARTAMOS_1', 'POR_EMPRESA_COSECHA', 11334.00, 1),
    (202612, 'OUT', 'COMPARTAMOS_2', 'POR_EMPRESA_COSECHA', 13334.00, 1),
    (202612, 'OUT', 'COMPARTAMOS_3', 'POR_EMPRESA_COSECHA', 13334.00, 1),
    (202612, 'OUT', 'WANDOO_1', 'POR_EMPRESA_COSECHA', 3334.00, 1);

-- 8. Nómina de asesores internos elegibles (KP INVEST) y empresas externas (OUT) para 202612
--    Verificada desde preflight productivo (09. GESTORES Y CANALES; excluye BOLSA, MONTOS=<250,
--    FALLECIDO, Armando Camones, Gisella Gaona, Judiciales y FinanCobro).
INSERT IGNORE INTO `asignaciones_asesores_elegibles` (`PERIODO`, `T_CANAL`, `GESTOR`, `ACTIVO`) VALUES
    (202612, 'KP INVEST', 'Akemy Flores', 1),
    (202612, 'KP INVEST', 'Cecilia Castañeda', 1),
    (202612, 'KP INVEST', 'David Reyes', 1),
    (202612, 'KP INVEST', 'Laura Salazar', 1),
    (202612, 'KP INVEST', 'Lupe Basurto', 1),
    (202612, 'KP INVEST', 'Manuel Moron', 1),
    (202612, 'KP INVEST', 'Maria Luisa Mora', 1),
    (202612, 'KP INVEST', 'Silvia Saravia', 1),
    (202612, 'KP INVEST', 'Vanessa Ruiz', 1),
    (202612, 'KP INVEST', 'Yuliana Pisfil', 1),
    (202612, 'OUT', 'ESCALL', 1),
    (202612, 'OUT', 'BKC', 1),
    (202612, 'OUT', 'JyC', 1);

-- 9. Semilla idempotente de la matriz comercial aprobada en `asignaciones_catalogo_mc`
--    Respeta estrictamente la PK productiva `SITUACION VARCHAR(100)` (sin columna ID) y
--    usa INSERT IGNORE para no sobrescribir ajustes manuales posteriores.
INSERT IGNORE INTO `asignaciones_catalogo_mc` (`SITUACION`, `MC`, `ACTIVO`) VALUES
    ('VIENEN PAGANDO', 'CD+', 1),
    ('YA_PAGO', 'CD+', 1),
    ('ABONOS_LIBRES', 'CD+', 1),
    ('CLIENTE_PAGO_PARCIALMENTE_DEUDA', 'CD+', 1),
    ('NEGOCIACION', 'CD+', 1),
    ('PROPUESTA_DE_PAGO', 'CD+', 1),
    ('RECORDATORIO_DE_PROMESAS', 'CD+', 1),
    ('SEGUIMIENTO_CONVENIO_VIGENTE', 'CD+', 1),
    ('CITA_TELEFONICA', 'CD+', 1),
    ('CITA', 'CD+', 1),
    ('RECIBIDO_POR_TITULAR', 'CD+', 1),
    ('CLIENTE_INSOLVENTE', 'CD-', 1),
    ('DIFICULTAD_DE_PAGO', 'CD-', 1),
    ('CLIENTE_LOCALIZADO_SIN_INTERES', 'CD-', 1),
    ('CLIENTE_RENUENTE', 'CD-', 1),
    ('DESACUERDO', 'CD-', 1),
    ('CLIENTE_CORTA_LA_LLAMADA', 'CD-', 1),
    ('MENSAJE_CON_CONYUGE', 'CI', 1),
    ('MENSAJE_CON_FAMILIAR', 'CI', 1),
    ('RECIBIDO_POR_FAMILIAR', 'CI', 1),
    ('MENSAJE_CON_TERCERO', 'CI', 1),
    ('FALLECIDO', 'CI', 1),
    ('TELEFONO_EQUIVOCADO', 'CI', 1),
    ('BAJO_PUERTA', 'NC', 1),
    ('CLIENTE_SE_MUDO', 'NC', 1),
    ('NO_VIVE_EN_DIRECCION', 'NC', 1),
    ('CORTAN_LLAMADA', 'NC', 1),
    ('CASILLA_DE_VOZ', 'NC', 1),
    ('DIRECCION_INCOMPLETA', 'NC', 1),
    ('NO_CONTESTA', 'NC', 1),
    ('ZONA_PELIGROSA', 'NC', 1),
    ('FS_NO_EXISTE', 'NC', 1),
    ('DIRECCION_NO_EXISTE', 'NC', 1),
    ('SIN GESTION', 'SG', 1);

-- 10. Catálogo mantenible de canales por gestor (`asignaciones_catalogo_canales`)
--     Fuente de verdad para sincronizar CANAL ('INTERNO'|'EXTERNO') y T_CANAL ('KP INVEST'|'OUT'|'JUDICIAL')
--     sin interferir con la elegibilidad de metas en `asignaciones_asesores_elegibles`.
CREATE TABLE IF NOT EXISTS `asignaciones_catalogo_canales` (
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

INSERT IGNORE INTO `asignaciones_catalogo_canales` (`GESTOR`, `CANAL`, `T_CANAL`, `ACTIVO`) VALUES
    ('ESCALL', 'EXTERNO', 'OUT', 1),
    ('BKC', 'EXTERNO', 'OUT', 1),
    ('JyC', 'EXTERNO', 'OUT', 1),
    ('Financobro', 'EXTERNO', 'OUT', 1),
    ('Gisella Gaona', 'EXTERNO', 'OUT', 1),
    ('Alfredo Takach', 'INTERNO', 'JUDICIAL', 1),
    ('Susana Alvarado', 'INTERNO', 'JUDICIAL', 1),
    ('BOLSA', 'INTERNO', 'KP INVEST', 1);
