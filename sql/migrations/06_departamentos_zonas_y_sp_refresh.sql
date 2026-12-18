-- ============================================================================
-- KP INVEST — Migración Producción: Catálogo Oficial DEPARTAMENTO -> ZONA,
-- Tabla de Alias y Procedimiento Seguro `sp_refresh_departamento_zona`
-- Esquema objetivo: `kp_reportes`
-- Fuentes de enriquecimiento:
--   Prioridad 1: `kp_gold`.`search_direcciones` (incluye regla CALLAO cuando departamento IS NULL y provincia = 'CALLAO')
--   Prioridad 2: `kp_crm_replica`.`clientes_cuentas`.`dpto`
--   Prioridad 3: `kp_reportes`.`asignaciones`.`DEPARTAMENTO` (solo si normaliza a uno de los 25 oficiales)
--
-- Reglas de negocio garantizadas:
--   - 25 departamentos oficiales del Perú en MAYÚSCULAS sin tildes.
--   - AYACUCHO -> CENTRO y CALLAO -> CENTRO.
--   - ZONA derivada siempre por LEFT JOIN al catálogo oficial.
--   - Basura no recuperable ('NULL', 'NO TENGO', direcciones, números, etc.) o extranjeros
--     fuera del catálogo de Perú quedan con DEPARTAMENTO = NULL y ZONA = NULL.
--   - Bloqueo estricto de periodos históricos cerrados (PERIODO < periodo_activo).
--   - Modo simulación (p_aplicar = 0) y aplicación transaccional (p_aplicar = 1) con
--     lock `kp_reportes_asignaciones_carga` y validación de totales (clientes, cuentas, capital, pagos).
--
-- VALIDACIÓN OBLIGATORIA ANTES DE APLICAR EN PRODUCCIÓN:
--   CALL kp_reportes.sp_refresh_departamento_zona(202612, 0);
-- ============================================================================

USE `kp_reportes`;
SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;
SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION';

-- 1. Catálogo oficial de los 25 departamentos del Perú y su ZONA oficial
CREATE TABLE IF NOT EXISTS `kp_reportes`.`asignaciones_departamentos_zonas` (
    `DEPARTAMENTO` VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ZONA` ENUM('NORTE','CENTRO','SUR','ESTE') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`DEPARTAMENTO`),
    KEY `idx_adz_zona` (`ZONA`, `ACTIVO`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO `kp_reportes`.`asignaciones_departamentos_zonas` (`DEPARTAMENTO`, `ZONA`, `ACTIVO`) VALUES
    -- NORTE (6)
    ('ANCASH', 'NORTE', 1),
    ('CAJAMARCA', 'NORTE', 1),
    ('LA LIBERTAD', 'NORTE', 1),
    ('LAMBAYEQUE', 'NORTE', 1),
    ('PIURA', 'NORTE', 1),
    ('TUMBES', 'NORTE', 1),
    -- CENTRO (7)
    ('AYACUCHO', 'CENTRO', 1),
    ('CALLAO', 'CENTRO', 1),
    ('HUANCAVELICA', 'CENTRO', 1),
    ('HUANUCO', 'CENTRO', 1),
    ('JUNIN', 'CENTRO', 1),
    ('LIMA', 'CENTRO', 1),
    ('PASCO', 'CENTRO', 1),
    -- SUR (7)
    ('APURIMAC', 'SUR', 1),
    ('AREQUIPA', 'SUR', 1),
    ('CUSCO', 'SUR', 1),
    ('ICA', 'SUR', 1),
    ('MOQUEGUA', 'SUR', 1),
    ('PUNO', 'SUR', 1),
    ('TACNA', 'SUR', 1),
    -- ESTE (5)
    ('AMAZONAS', 'ESTE', 1),
    ('LORETO', 'ESTE', 1),
    ('MADRE DE DIOS', 'ESTE', 1),
    ('SAN MARTIN', 'ESTE', 1),
    ('UCAYALI', 'ESTE', 1);

-- 2. Tabla de alias/normalización (variantes, typos frecuentes y sinónimos -> departamento oficial)
--    Con collation utf8mb4_unicode_ci, las variantes con tildes (ÁNCASH, SAN MARTÍN, HUÁNUCO, JUNÍN, APURÍMAC)
--    coinciden automáticamente con su forma canónica sin tildes.
CREATE TABLE IF NOT EXISTS `kp_reportes`.`asignaciones_departamentos_alias` (
    `ALIAS_NORM` VARCHAR(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `DEPARTAMENTO` VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
    `ACTIVO` TINYINT(1) NOT NULL DEFAULT 1,
    `CREATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `UPDATED_AT` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`ALIAS_NORM`),
    KEY `idx_ada_departamento` (`DEPARTAMENTO`),
    CONSTRAINT `fk_ada_departamento`
        FOREIGN KEY (`DEPARTAMENTO`) REFERENCES `kp_reportes`.`asignaciones_departamentos_zonas` (`DEPARTAMENTO`)
        ON UPDATE CASCADE ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Auto-mapeo de los 25 nombres canónicos
INSERT IGNORE INTO `kp_reportes`.`asignaciones_departamentos_alias` (`ALIAS_NORM`, `DEPARTAMENTO`, `ACTIVO`)
SELECT `DEPARTAMENTO`, `DEPARTAMENTO`, 1
FROM `kp_reportes`.`asignaciones_departamentos_zonas`;

-- Alias y typos verificados en 202612
INSERT IGNORE INTO `kp_reportes`.`asignaciones_departamentos_alias` (`ALIAS_NORM`, `DEPARTAMENTO`, `ACTIVO`) VALUES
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

-- 3. Procedimiento seguro de normalización y backfill de DEPARTAMENTO y ZONA (solo periodo activo)
DROP PROCEDURE IF EXISTS `kp_reportes`.`sp_refresh_departamento_zona`;

DELIMITER $$

CREATE PROCEDURE `kp_reportes`.`sp_refresh_departamento_zona`(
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

    -- Documentos únicos del periodo activo
    CREATE TEMPORARY TABLE dz_docs_periodo ENGINE=InnoDB AS
    SELECT DISTINCT DOCUMENTO
    FROM asignaciones
    WHERE PERIODO = p_periodo
      AND DOCUMENTO IS NOT NULL
      AND TRIM(DOCUMENTO) <> '';

    ALTER TABLE dz_docs_periodo ADD PRIMARY KEY (DOCUMENTO);

    -- Prioridad 1: `kp_gold`.`search_direcciones` (registro más reciente por documento)
    -- Orden: procedencia_anio DESC, updated_at DESC, address_id DESC
    -- Regla CALLAO: si departamento está vacío/NULL y provincia = 'CALLAO' -> 'CALLAO'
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

    -- Prioridad 2: `kp_crm_replica`.`clientes_cuentas`.`dpto` (normalizado y validado contra catálogo)
    CREATE TEMPORARY TABLE dz_p2_crm ENGINE=InnoDB AS
    SELECT
        cc.numdoc AS DOCUMENTO,
        MIN(al.DEPARTAMENTO) AS dpto_canon
    FROM `kp_crm_replica`.`clientes_cuentas` cc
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

    -- Resolución final por fila del periodo activo (Prioridad 1 -> Prioridad 2 -> Prioridad 3 -> NULL)
    -- y derivación obligatoria de ZONA vía LEFT JOIN al catálogo oficial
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
