-- ============================================================================
-- KP CRM Sync V3 - RUST-REPORT-03 Procedimiento Completo de Referencia (Lab)
-- Normalizado con periodo dinámico America/Lima, tabla de exclusiones dinámica,
-- bloqueo de periodos históricos y aplicación de cambios válidos aunque existan excepciones.
-- ============================================================================

USE `kp_reportes_v16_test`;
SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;
SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION';

DROP PROCEDURE IF EXISTS `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor_202612`;
DROP PROCEDURE IF EXISTS `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor`;

DELIMITER $$

CREATE PROCEDURE `kp_reportes_v16_test`.`sp_refresh_nuevo_gestor`(
    IN p_periodo INT,
    IN p_aplicar TINYINT
)
BEGIN
    DECLARE v_lock INT DEFAULT 0;
    DECLARE v_periodo_actual INT DEFAULT 0;
    DECLARE v_excluidas_table VARCHAR(64) DEFAULT '';
    DECLARE v_cambios INT DEFAULT 0;
    DECLARE v_excepciones INT DEFAULT 0;
    DECLARE v_actualizados INT DEFAULT 0;
    DECLARE v_registrados INT DEFAULT 0;
    DECLARE v_run CHAR(36);

    DECLARE v_clientes_antes BIGINT;
    DECLARE v_cuentas_antes BIGINT;
    DECLARE v_capital_antes DECIMAL(30,2);
    DECLARE v_pagos_antes DECIMAL(30,2);

    DECLARE v_clientes_despues BIGINT;
    DECLARE v_cuentas_despues BIGINT;
    DECLARE v_capital_despues DECIMAL(30,2);
    DECLARE v_pagos_despues DECIMAL(30,2);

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

    SET v_excluidas_table = CONCAT('asignaciones_excluidas_', p_periodo);
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = v_excluidas_table
          AND ENGINE = 'InnoDB'
    ) THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Falta tabla de exclusiones para el periodo activo';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM asignaciones WHERE PERIODO = p_periodo LIMIT 1) THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Periodo activo no publicado en asignaciones';
    END IF;

    SET v_run = UUID();

    DROP TEMPORARY TABLE IF EXISTS
        ng_canal_map, ng_cuentas, ng_aprobadas, ng_candidatos, ng_ultimo,
        ng_gestores, ng_consolidado, ng_reporte, ng_cambios;

    CREATE TEMPORARY TABLE ng_canal_map (
        gestor_norm VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
        CANAL VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
        T_CANAL VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
        PRIMARY KEY (gestor_norm)
    ) ENGINE=InnoDB;

    IF EXISTS (
        SELECT 1 FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'asignaciones_catalogo_canales'
    ) THEN
        INSERT IGNORE INTO ng_canal_map (gestor_norm, CANAL, T_CANAL)
        SELECT
            UPPER(TRIM(REPLACE(GESTOR, CONVERT(0xC2A0 USING utf8mb4), ' '))),
            CAST(CANAL AS CHAR(100)),
            CAST(T_CANAL AS CHAR(100))
        FROM asignaciones_catalogo_canales
        WHERE ACTIVO = 1;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'asignaciones_asesores_elegibles'
    ) THEN
        INSERT IGNORE INTO ng_canal_map (gestor_norm, CANAL, T_CANAL)
        SELECT
            UPPER(TRIM(REPLACE(GESTOR, CONVERT(0xC2A0 USING utf8mb4), ' '))),
            CASE WHEN UPPER(TRIM(T_CANAL)) = 'OUT' THEN 'EXTERNO' ELSE 'INTERNO' END,
            CAST(T_CANAL AS CHAR(100))
        FROM asignaciones_asesores_elegibles
        WHERE PERIODO = p_periodo AND ACTIVO = 1;
    END IF;

    CREATE TEMPORARY TABLE ng_cuentas ENGINE=InnoDB AS
    SELECT
        id,
        numdoc,
        operacion,
        entidad,
        cosecha,
        COUNT(*) OVER (PARTITION BY numdoc, operacion) AS coincidencias
    FROM `kp_crm_replica_v16_test`.`clientes_cuentas`;

    ALTER TABLE ng_cuentas
        ADD PRIMARY KEY (id),
        ADD INDEX idx_doc_op (numdoc, operacion);

    CREATE TEMPORARY TABLE ng_aprobadas ENGINE=InnoDB AS
    SELECT
        id,
        cliente_cuenta_id,
        numdoc,
        operacion,
        asesor_destino_user_id,
        name,
        fecha_solicitud
    FROM `kp_crm_replica_v16_test`.`asignar_clientes`
    WHERE estado = 'aprobada';

    ALTER TABLE ng_aprobadas
        ADD PRIMARY KEY (id),
        ADD INDEX idx_cuenta (cliente_cuenta_id),
        ADD INDEX idx_doc_op (numdoc, operacion);

    CREATE TEMPORARY TABLE ng_candidatos ENGINE=InnoDB AS
    SELECT
        c.id AS cuenta_id,
        a.id AS asignacion_id,
        a.asesor_destino_user_id,
        a.name,
        a.fecha_solicitud
    FROM ng_cuentas c
    STRAIGHT_JOIN ng_aprobadas a
        ON a.cliente_cuenta_id = c.id;

    INSERT INTO ng_candidatos
    SELECT
        c.id,
        a.id,
        a.asesor_destino_user_id,
        a.name,
        a.fecha_solicitud
    FROM ng_cuentas c
    STRAIGHT_JOIN ng_aprobadas a
        ON a.numdoc = c.numdoc
       AND a.operacion = c.operacion
    WHERE c.coincidencias = 1
      AND NOT (a.cliente_cuenta_id <=> c.id);

    ALTER TABLE ng_candidatos
        ADD PRIMARY KEY (cuenta_id, asignacion_id);

    CREATE TEMPORARY TABLE ng_ultimo ENGINE=InnoDB AS
    SELECT cuenta_id, asignacion_id, asesor_destino_user_id, name
    FROM (
        SELECT
            c.*,
            ROW_NUMBER() OVER (
                PARTITION BY cuenta_id
                ORDER BY COALESCE(fecha_solicitud, '1970-01-01') DESC, asignacion_id DESC
            ) AS rn
        FROM ng_candidatos c
    ) t
    WHERE rn = 1;

    ALTER TABLE ng_ultimo ADD PRIMARY KEY (cuenta_id);

    CREATE TEMPORARY TABLE ng_gestores ENGINE=InnoDB AS
    SELECT
        c.numdoc,
        c.entidad,
        c.cosecha,
        COALESCE(
            NULLIF(
                TRIM(REPLACE(COALESCE(u.name, a.name), CONVERT(0xC2A0 USING utf8mb4), ' ')),
                ''
            ),
            'SIN ASIGNAR'
        ) AS gestor
    FROM ng_cuentas c
    LEFT JOIN ng_ultimo a ON a.cuenta_id = c.id
    LEFT JOIN `kp_crm_replica_v16_test`.`users` u ON u.id = a.asesor_destino_user_id;

    CREATE TEMPORARY TABLE ng_consolidado ENGINE=InnoDB AS
    SELECT
        numdoc,
        entidad,
        cosecha,
        COUNT(*) AS cuentas_crm,
        CASE
            WHEN COUNT(DISTINCT gestor) = 1 THEN MAX(gestor)
            ELSE 'MULTIPLES GESTORES'
        END AS gestor_crm
    FROM ng_gestores
    GROUP BY numdoc, entidad, cosecha;

    ALTER TABLE ng_consolidado ADD INDEX idx_cliente (numdoc, entidad, cosecha);

    CREATE TEMPORARY TABLE ng_reporte ENGINE=InnoDB AS
    SELECT ID, DOCUMENTO, ENTIDAD, COSECHA, NUEVO_GESTOR, CANAL, T_CANAL, FLG_CUENTAS, DEUDA_CAPITAL, 'OPERATIVA' AS ubicacion
    FROM asignaciones
    WHERE PERIODO = p_periodo;

    SET @v_full_exc_sql = CONCAT(
        'INSERT INTO ng_reporte ',
        'SELECT ID, DOCUMENTO, ENTIDAD, COSECHA, NUEVO_GESTOR, NULL AS CANAL, NULL AS T_CANAL, FLG_CUENTAS, DEUDA_CAPITAL, ''EXCLUIDA'' ',
        'FROM `', REPLACE(DATABASE(), '`', '``'), '`.`', v_excluidas_table, '` ',
        'WHERE PERIODO = ?'
    );
    SET @v_full_exc_periodo = p_periodo;
    PREPARE ng_full_exc_stmt FROM @v_full_exc_sql;
    EXECUTE ng_full_exc_stmt USING @v_full_exc_periodo;
    DEALLOCATE PREPARE ng_full_exc_stmt;

    CREATE TEMPORARY TABLE ng_cambios ENGINE=InnoDB AS
    SELECT
        a.ID,
        a.DOCUMENTO,
        a.COSECHA,
        a.NUEVO_GESTOR AS gestor_anterior,
        c.gestor_crm AS gestor_nuevo,
        a.CANAL AS canal_anterior,
        a.T_CANAL AS t_canal_anterior,
        COALESCE(
            cm.CANAL,
            CASE
                WHEN UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                     IN ('ESCALL', 'BKC', 'JYC', 'FINANCOBRO', 'GISELLA GAONA') THEN 'EXTERNO'
                ELSE 'INTERNO'
            END
        ) AS canal_nuevo,
        COALESCE(
            cm.T_CANAL,
            CASE
                WHEN UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                     IN ('ALFREDO TAKACH', 'SUSANA ALVARADO')
                  OR UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                     LIKE '%JUDICIAL%' THEN 'JUDICIAL'
                WHEN UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                     IN ('ESCALL', 'BKC', 'JYC', 'FINANCOBRO', 'GISELLA GAONA') THEN 'OUT'
                ELSE 'KP INVEST'
            END
        ) AS t_canal_nuevo,
        a.FLG_CUENTAS,
        a.DEUDA_CAPITAL,
        a.ubicacion,
        CASE
            WHEN c.numdoc IS NULL THEN 'SIN CUENTA EN CRM'
            WHEN a.FLG_CUENTAS <> c.cuentas_crm THEN 'REVISAR CUENTAS'
            WHEN c.gestor_crm = 'MULTIPLES GESTORES' THEN 'REVISAR OPERACIONES'
            WHEN c.gestor_crm = 'SIN ASIGNAR' THEN 'REVISAR ASIGNACION'
            WHEN a.ubicacion = 'OPERATIVA'
                 AND c.gestor_crm IN ('Cancelados', 'Consorcio De Abogados Del Perú', 'Recupera Asociados')
                THEN 'EXCLUIR'
            WHEN a.ubicacion = 'EXCLUIDA'
                 AND c.gestor_crm NOT IN ('Cancelados', 'Consorcio De Abogados Del Perú', 'Recupera Asociados')
                THEN 'REINCORPORAR'
            WHEN a.ubicacion = 'EXCLUIDA' THEN 'ACTUALIZAR EXCLUSION'
            ELSE 'ACTUALIZAR GESTOR'
        END AS accion
    FROM ng_reporte a
    LEFT JOIN ng_consolidado c
        ON c.numdoc = a.DOCUMENTO
       AND c.entidad <=> a.ENTIDAD
       AND c.cosecha <=> a.COSECHA
    LEFT JOIN ng_canal_map cm
        ON cm.gestor_norm = UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
    WHERE NOT (a.NUEVO_GESTOR <=> c.gestor_crm)
       OR NOT (a.FLG_CUENTAS <=> c.cuentas_crm)
       OR (
           a.ubicacion = 'OPERATIVA'
           AND c.numdoc IS NOT NULL
           AND c.gestor_crm NOT IN ('MULTIPLES GESTORES', 'SIN ASIGNAR', 'Cancelados', 'Consorcio De Abogados Del Perú', 'Recupera Asociados')
           AND (
               NOT (a.CANAL <=> COALESCE(
                   cm.CANAL,
                   CASE
                       WHEN UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                            IN ('ESCALL', 'BKC', 'JYC', 'FINANCOBRO', 'GISELLA GAONA') THEN 'EXTERNO'
                       ELSE 'INTERNO'
                   END
               ))
               OR NOT (a.T_CANAL <=> COALESCE(
                   cm.T_CANAL,
                   CASE
                       WHEN UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                            IN ('ALFREDO TAKACH', 'SUSANA ALVARADO')
                         OR UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                            LIKE '%JUDICIAL%' THEN 'JUDICIAL'
                       WHEN UPPER(TRIM(REPLACE(COALESCE(c.gestor_crm, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')))
                            IN ('ESCALL', 'BKC', 'JYC', 'FINANCOBRO', 'GISELLA GAONA') THEN 'OUT'
                       ELSE 'KP INVEST'
                   END
               ))
           )
       )
       OR (
           a.ubicacion = 'OPERATIVA'
           AND c.gestor_crm IN ('Cancelados', 'Consorcio De Abogados Del Perú', 'Recupera Asociados')
       )
       OR (
           a.ubicacion = 'EXCLUIDA'
           AND c.gestor_crm NOT IN ('Cancelados', 'Consorcio De Abogados Del Perú', 'Recupera Asociados')
       );

    ALTER TABLE ng_cambios ADD INDEX idx_id (ID), ADD INDEX idx_accion (accion);

    SELECT
        COALESCE(SUM(accion = 'ACTUALIZAR GESTOR'), 0),
        COALESCE(SUM(accion <> 'ACTUALIZAR GESTOR'), 0)
    INTO v_cambios, v_excepciones
    FROM ng_cambios;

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

        INSERT INTO asignaciones_log_gestores (
            run_id, periodo, reporte_id, documento, cosecha,
            gestor_anterior, gestor_nuevo, fecha_cambio
        )
        SELECT
            v_run, p_periodo, a.ID, a.DOCUMENTO, a.COSECHA,
            a.NUEVO_GESTOR, c.gestor_nuevo, UTC_TIMESTAMP(6)
        FROM asignaciones a
        INNER JOIN ng_cambios c ON c.ID = a.ID
        WHERE a.PERIODO = p_periodo
          AND c.accion = 'ACTUALIZAR GESTOR'
          AND c.ubicacion = 'OPERATIVA'
          AND a.NUEVO_GESTOR <=> c.gestor_anterior
          AND a.CANAL <=> c.canal_anterior
          AND a.T_CANAL <=> c.t_canal_anterior;

        SET v_registrados = ROW_COUNT();
        IF v_registrados <> v_cambios THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Error de control en auditoria';
        END IF;

        UPDATE asignaciones a
        INNER JOIN ng_cambios c ON c.ID = a.ID
        SET a.NUEVO_GESTOR = c.gestor_nuevo,
            a.CANAL = c.canal_nuevo,
            a.T_CANAL = c.t_canal_nuevo
        WHERE a.PERIODO = p_periodo
          AND c.accion = 'ACTUALIZAR GESTOR'
          AND c.ubicacion = 'OPERATIVA'
          AND a.NUEVO_GESTOR <=> c.gestor_anterior
          AND a.CANAL <=> c.canal_anterior
          AND a.T_CANAL <=> c.t_canal_anterior;

        SET v_actualizados = ROW_COUNT();
        IF v_actualizados <> v_cambios THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Cantidad actualizada incorrecta';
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
        v_run AS EJECUCION,
        v_cambios AS CAMBIOS_DETECTADOS,
        v_excepciones AS EXCEPCIONES,
        v_registrados AS REGISTRADOS,
        v_actualizados AS ACTUALIZADOS,
        CASE
            WHEN p_aplicar = 1 AND v_excepciones > 0 AND v_actualizados > 0 THEN 'APLICADO CON EXCEPCIONES'
            WHEN v_excepciones > 0 THEN 'REQUIERE REVISION'
            WHEN p_aplicar = 0 THEN 'SIMULACION COMPLETADA'
            ELSE 'ACTUALIZACION COMPLETADA'
        END AS RESULTADO;

    DROP TEMPORARY TABLE IF EXISTS
        ng_canal_map, ng_cuentas, ng_aprobadas, ng_candidatos, ng_ultimo,
        ng_gestores, ng_consolidado, ng_reporte, ng_cambios;

    DO RELEASE_LOCK('kp_reportes_asignaciones_carga');
END$$

DELIMITER ;
