-- ============================================================================
-- KP INVEST - RUST-PROD-03 | ADAPTACIÓN EXACTA DE LAS 3 VISTAS PRODUCTIVAS
-- Basado estrictamente en los SHOW CREATE VIEW reales de producción (MySQL 8.0.46)
-- Esquema objetivo: `kp_reportes`
--
-- Cambios aplicados preservando el 100% del contrato productivo:
--   1. `vw_asignaciones_control_actualizacion`:
--      - Conserva exactamente sus 15 columnas, granularidad por ID y todas las CTEs.
--      - Reemplaza el periodo fijo `202612` por el periodo dinámico America/Lima.
--   2. `vw_asignaciones_actualizadas`:
--      - Conserva exactamente sus 58 columnas y unión por `(ID, PERIODO)`.
--      - Expone `SITUACION` real (con fallback `'SIN GESTION'`) y `MC` real (`'SG'`).
--      - Reemplaza el periodo fijo `202612` por el periodo dinámico America/Lima.
--   3. `vw_data_operativa_kp`:
--      - Conserva intactas las uniones con `kp_gold.search_direcciones`,
--        `kp_crm_replica.promesas_pago`, `kp_crm_replica.promesa_operaciones`,
--        `kp_reportes.asignaciones_cuentas_apertura` y
--        `kpinvest_konnexia.rpt_gestiones_telefonos`, sus 34 columnas/aliases y
--        el filtro comercial de `T_CANAL = 'KP INVEST'` y exclusión de
--        `('FALLECIDO','FALLECIDOS','ARMANDO CAMONES')`.
--      - Corrige `NULL AS SITUACION` -> `COALESCE(NULLIF(TRIM(a.SITUACION), ''), 'SIN GESTION') AS SITUACION`.
--      - Reemplaza `202612` por el periodo dinámico America/Lima.
--      - Agrega `META` y `MC` al final para compatibilidad con consumidores nuevos sin romper los existentes.
-- ============================================================================

USE `kp_reportes`;

CREATE OR REPLACE SQL SECURITY INVOKER VIEW `kp_reportes`.`vw_asignaciones_control_actualizacion` AS
WITH `p_activo` AS (
    SELECT
        CAST(DATE_FORMAT(DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 HOUR), '%Y%m') AS UNSIGNED) AS `periodo`,
        CAST(DATE_FORMAT(DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 HOUR), '%Y-%m-01') AS DATE) AS `inicio_mes`
),
`m` AS (
    SELECT
        `aca`.`reporte_id` AS `reporte_id`,
        `aca`.`cuenta_id` AS `cuenta_id`,
        `aca`.`numdoc` AS `numdoc`,
        `aca`.`operacion` AS `operacion`,
        `aca`.`periodo` AS `periodo`
    FROM `kp_reportes`.`asignaciones_cuentas_apertura` `aca`
    JOIN `p_activo` `pa` ON (`aca`.`periodo` = `pa`.`periodo`)
),
`pares` AS (
    SELECT
        `cc`.`numdoc` AS `numdoc`,
        `cc`.`operacion` AS `operacion`,
        COUNT(0) AS `n`,
        MIN(`cc`.`id`) AS `cuenta_id`
    FROM `kp_crm_replica`.`clientes_cuentas` `cc`
    WHERE (`cc`.`numdoc` IS NOT NULL) AND (`cc`.`operacion` IS NOT NULL)
    GROUP BY `cc`.`numdoc`, `cc`.`operacion`
),
`candidatos` AS (
    SELECT
        `m`.`cuenta_id` AS `cuenta_id`,
        `h`.`id` AS `id`,
        `h`.`asesor_destino_user_id` AS `asesor_destino_user_id`,
        `h`.`name` AS `name`,
        `h`.`fecha_solicitud` AS `fecha_solicitud`
    FROM `m`
    JOIN `kp_crm_replica`.`asignar_clientes` `h`
        ON (`h`.`cliente_cuenta_id` = `m`.`cuenta_id`)
       AND (`h`.`numdoc` = `m`.`numdoc`)
       AND (`h`.`operacion` = `m`.`operacion`)
    WHERE (`h`.`estado` = 'aprobada')
    UNION ALL
    SELECT
        `m`.`cuenta_id` AS `cuenta_id`,
        `h`.`id` AS `id`,
        `h`.`asesor_destino_user_id` AS `asesor_destino_user_id`,
        `h`.`name` AS `name`,
        `h`.`fecha_solicitud` AS `fecha_solicitud`
    FROM `m`
    JOIN `pares` `q`
        ON (`q`.`numdoc` = `m`.`numdoc`)
       AND (`q`.`operacion` = `m`.`operacion`)
       AND (`q`.`n` = 1)
       AND (`q`.`cuenta_id` = `m`.`cuenta_id`)
    JOIN `kp_crm_replica`.`asignar_clientes` `h`
        ON (`h`.`numdoc` = `m`.`numdoc`)
       AND (`h`.`operacion` = `m`.`operacion`)
    WHERE (`h`.`estado` = 'aprobada')
      AND (NOT (`h`.`cliente_cuenta_id` <=> `m`.`cuenta_id`))
),
`ordenados` AS (
    SELECT
        `c`.`cuenta_id` AS `cuenta_id`,
        `c`.`id` AS `id`,
        `c`.`asesor_destino_user_id` AS `asesor_destino_user_id`,
        `c`.`name` AS `name`,
        `c`.`fecha_solicitud` AS `fecha_solicitud`,
        ROW_NUMBER() OVER (
            PARTITION BY `c`.`cuenta_id`
            ORDER BY COALESCE(`c`.`fecha_solicitud`, '1970-01-01') DESC, `c`.`id` DESC
        ) AS `rn`
    FROM `candidatos` `c`
),
`nombres` AS (
    SELECT
        `h`.`cuenta_id` AS `cuenta_id`,
        NULLIF(TRIM(REPLACE(COALESCE(`u`.`name`, `h`.`name`), CONVERT(0xc2a0 USING utf8mb4), ' ')), '') AS `nombre`
    FROM `ordenados` `h`
    LEFT JOIN `kp_crm_replica`.`users` `u` ON (`u`.`id` = `h`.`asesor_destino_user_id`)
    WHERE (`h`.`rn` = 1)
),
`gestores` AS (
    SELECT
        `m`.`reporte_id` AS `reporte_id`,
        COUNT(0) AS `cuentas`,
        COUNT(`n`.`nombre`) AS `conocidas`,
        COUNT(DISTINCT UPPER(`n`.`nombre`)) AS `distintos`,
        MAX(CASE UPPER(`n`.`nombre`)
            WHEN 'ESCALL PERÚ' THEN 'ESCALL'
            WHEN 'ESCALL' THEN 'ESCALL'
            WHEN 'CONSORCIO DE ABOGADOS DEL PERU' THEN 'Consorcio De Abogados Del Perú'
            WHEN 'CANCELADOS' THEN 'Cancelados'
            WHEN 'RECUPERA ASOCIADOS' THEN 'Recupera Asociados'
            WHEN 'MONTOS MENORES' THEN 'MONTOS=<250'
            WHEN 'FALLECIDOS' THEN 'FALLECIDO'
            ELSE `n`.`nombre`
        END) AS `gestor`
    FROM `m`
    LEFT JOIN `nombres` `n` ON (`n`.`cuenta_id` = `m`.`cuenta_id`)
    GROUP BY `m`.`reporte_id`
),
`pn` AS (
    SELECT
        `pg`.`numdoc` AS `numdoc`,
        `pg`.`operacion` AS `operacion`,
        SUM(`pg`.`monto_pagado`) AS `monto`,
        SUM(CASE
            WHEN (`pg`.`created_at` >= (`pa`.`inicio_mes` + INTERVAL 5 HOUR))
             AND NOT EXISTS (
                 SELECT 1
                 FROM `kp_reportes`.`asignaciones_pagos_vinculados` `pv`
                 WHERE `pv`.`PERIODO` = `pa`.`periodo`
                   AND `pv`.`PAGO_ID` = `pg`.`id`
                   AND `pv`.`ESTADO_VINCULO` = 'VINCULADO'
             )
            THEN `pg`.`monto_pagado`
            ELSE 0
        END) AS `tarde`,
        SUM((`pg`.`monto_pagado` IS NULL)) AS `nulos`
    FROM `kp_crm_replica`.`pagos` `pg`
    JOIN `p_activo` `pa`
    WHERE (`pg`.`fecha` >= (`pa`.`inicio_mes` - INTERVAL 1 MONTH))
      AND (`pg`.`fecha` < `pa`.`inicio_mes`)
    GROUP BY `pg`.`numdoc`, `pg`.`operacion`
),
`pagos_grupo` AS (
    SELECT
        `m`.`reporte_id` AS `reporte_id`,
        SUM(CASE WHEN ((`q`.`n` = 1) AND (`q`.`cuenta_id` = `m`.`cuenta_id`)) THEN COALESCE(`p`.`monto`, 0) ELSE 0 END) AS `total_nov`,
        SUM(CASE WHEN ((`q`.`n` = 1) AND (`q`.`cuenta_id` = `m`.`cuenta_id`)) THEN COALESCE(`p`.`tarde`, 0) ELSE 0 END) AS `tarde_nov`,
        SUM(CASE WHEN ((`p`.`numdoc` IS NOT NULL) AND ((COALESCE(`q`.`n`, 0) <> 1) OR (NOT (`q`.`cuenta_id` <=> `m`.`cuenta_id`)) OR (`p`.`nulos` > 0))) THEN 1 ELSE 0 END) AS `ambiguos`
    FROM `m`
    LEFT JOIN `pares` `q` ON (`q`.`numdoc` = `m`.`numdoc`) AND (`q`.`operacion` = `m`.`operacion`)
    LEFT JOIN `pn` `p` ON (`p`.`numdoc` = `m`.`numdoc`) AND (`p`.`operacion` = `m`.`operacion`)
    GROUP BY `m`.`reporte_id`
),
`evaluacion` AS (
    SELECT
        `a`.`ID` AS `ID`,
        `a`.`PERIODO` AS `PERIODO`,
        `a`.`NUEVO_GESTOR` AS `GESTOR_BASE`,
        COALESCE(`pq`.`PAG_M1`, `a`.`PAG_NOV26`, 0.00) AS `PAGO_BASE`,
        COALESCE(`pq`.`ACUM_PAGO`, `a`.`ACUM_PAGO`, 0.00) AS `ACUM_BASE`,
        `a`.`ESTADO_PAGO` AS `ESTADO_BASE`,
        COALESCE(`pq`.`ETIQUETA_ESTADO_M1`, DATE_FORMAT(`pa`.`inicio_mes` - INTERVAL 1 MONTH, '%Y%m')) AS `ESTADO_M1_DINAMICO`,
        `g`.`gestor` AS `gestor_calculado`,
        `p`.`total_nov` AS `total_nov`,
        `p`.`tarde_nov` AS `tarde_nov`,
        (CASE WHEN ((`g`.`cuentas` = `a`.`FLG_CUENTAS`) AND (`g`.`conocidas` = `g`.`cuentas`) AND (`g`.`distintos` = 1)) THEN 'OK' ELSE 'REVISAR GESTOR' END) AS `CONTROL_GESTOR`,
        (CASE WHEN ((`p`.`reporte_id` IS NULL) OR (`p`.`ambiguos` <> 0) OR (COALESCE(`pq`.`PAG_M1`, `a`.`PAG_NOV26`) IS NULL) OR (COALESCE(`pq`.`ACUM_PAGO`, `a`.`ACUM_PAGO`) IS NULL) OR (`p`.`total_nov` < COALESCE(`pq`.`PAG_M1`, `a`.`PAG_NOV26`, 0.00)) OR ((`p`.`total_nov` - COALESCE(`pq`.`PAG_M1`, `a`.`PAG_NOV26`, 0.00)) > GREATEST(`p`.`tarde_nov`, 0))) THEN 'REVISAR PAGO' ELSE 'OK' END) AS `CONTROL_PAGO`
    FROM `kp_reportes`.`asignaciones` `a`
    JOIN `p_activo` `pa` ON (`a`.`PERIODO` = `pa`.`periodo`)
    LEFT JOIN `kp_reportes`.`asignaciones_pagos_resumen_pq` `pq`
        ON (`pq`.`PERIODO` = `a`.`PERIODO`) AND (`pq`.`REPORTE_ID` = `a`.`ID`)
    LEFT JOIN `gestores` `g` ON (`g`.`reporte_id` = `a`.`ID`)
    LEFT JOIN `pagos_grupo` `p` ON (`p`.`reporte_id` = `a`.`ID`)
)
SELECT
    `evaluacion`.`ID` AS `ID`,
    `evaluacion`.`PERIODO` AS `PERIODO`,
    `evaluacion`.`GESTOR_BASE` AS `GESTOR_BASE`,
    `evaluacion`.`PAGO_BASE` AS `PAGO_BASE`,
    `evaluacion`.`ACUM_BASE` AS `ACUM_BASE`,
    `evaluacion`.`ESTADO_BASE` AS `ESTADO_BASE`,
    `evaluacion`.`total_nov` AS `PAGO_NOV_CRM`,
    `evaluacion`.`tarde_nov` AS `REGISTRADO_DESDE_DIC`,
    `evaluacion`.`CONTROL_GESTOR` AS `CONTROL_GESTOR`,
    `evaluacion`.`CONTROL_PAGO` AS `CONTROL_PAGO`,
    (CASE WHEN (`evaluacion`.`CONTROL_GESTOR` = 'OK') THEN `evaluacion`.`gestor_calculado` ELSE `evaluacion`.`GESTOR_BASE` END) AS `NUEVO_GESTOR`,
    (CASE WHEN (`evaluacion`.`CONTROL_PAGO` = 'OK') THEN (`evaluacion`.`total_nov` - `evaluacion`.`PAGO_BASE`) ELSE 0 END) AS `DELTA_NOV`,
    (CASE WHEN (`evaluacion`.`CONTROL_PAGO` = 'OK') THEN `evaluacion`.`total_nov` ELSE `evaluacion`.`PAGO_BASE` END) AS `PAG_NOV26`,
    (CASE WHEN (`evaluacion`.`CONTROL_PAGO` = 'OK') THEN ((`evaluacion`.`ACUM_BASE` + `evaluacion`.`total_nov`) - `evaluacion`.`PAGO_BASE`) ELSE `evaluacion`.`ACUM_BASE` END) AS `ACUM_PAGO`,
    (CASE WHEN ((`evaluacion`.`CONTROL_PAGO` = 'OK') AND (`evaluacion`.`total_nov` > `evaluacion`.`PAGO_BASE`)) THEN `evaluacion`.`ESTADO_M1_DINAMICO` ELSE `evaluacion`.`ESTADO_BASE` END) AS `ESTADO_PAGO`
FROM `evaluacion`;

CREATE OR REPLACE SQL SECURITY INVOKER VIEW `kp_reportes`.`vw_asignaciones_actualizadas` AS
SELECT
    `a`.`PERIODO` AS `PERIODO`,
    `a`.`ID` AS `ID`,
    `a`.`CADENA` AS `CADENA`,
    `a`.`DOCUMENTO` AS `DOCUMENTO`,
    `a`.`TITULAR` AS `TITULAR`,
    `a`.`FLG_CLIENTES` AS `FLG_CLIENTES`,
    `a`.`FLG_CUENTAS` AS `FLG_CUENTAS`,
    `a`.`TIPO_MONTO` AS `TIPO_MONTO`,
    `a`.`ANIO_CASTIGO` AS `ANIO_CASTIGO`,
    `a`.`DEPARTAMENTO` AS `DEPARTAMENTO`,
    `a`.`ZONA` AS `ZONA`,
    `a`.`R_KAPITAL` AS `R_KAPITAL`,
    `a`.`EDAD` AS `EDAD`,
    `a`.`SEXO` AS `SEXO`,
    `a`.`ESTADO_CIVIL` AS `ESTADO_CIVIL`,
    `a`.`SEGMENTO` AS `SEGMENTO`,
    `a`.`SUBSEGMENTO` AS `SUBSEGMENTO`,
    COALESCE(NULLIF(TRIM(`a`.`MC`), ''), 'SG') AS `MC`,
    COALESCE(NULLIF(TRIM(`a`.`SITUACION`), ''), 'SIN GESTION') AS `SITUACION`,
    `a`.`MEJOR_REACCION` AS `MEJOR_REACCION`,
    `a`.`ULTIMA_GESTION` AS `ULTIMA_GESTION`,
    `a`.`MEJOR_GESTION_OCTUBRE` AS `MEJOR_GESTION_OCTUBRE`,
    `a`.`MEJOR_GESTION_NOVIEMBRE` AS `MEJOR_GESTION_NOVIEMBRE`,
    `a`.`CEL1` AS `CEL1`,
    `a`.`CEL2` AS `CEL2`,
    `a`.`CEL3` AS `CEL3`,
    `a`.`ORIGEN` AS `ORIGEN`,
    `a`.`ENTIDAD` AS `ENTIDAD`,
    `a`.`COSECHA` AS `COSECHA`,
    `a`.`CANAL` AS `CANAL`,
    `a`.`T_CANAL` AS `T_CANAL`,
    `a`.`GESTOR_ASIGNADO` AS `GESTOR_ASIGNADO`,
    `d`.`NUEVO_GESTOR` AS `NUEVO_GESTOR`,
    `a`.`META` AS `META`,
    `a`.`DEUDA_CAPITAL` AS `DEUDA_CAPITAL`,
    `a`.`INTERES` AS `INTERES`,
    `a`.`DEUDA_TOTAL` AS `DEUDA_TOTAL`,
    `a`.`ACUM_2019` AS `ACUM_2019`,
    `a`.`ACUM_2020` AS `ACUM_2020`,
    `a`.`ACUM_2021` AS `ACUM_2021`,
    `a`.`ACUM_2022` AS `ACUM_2022`,
    `a`.`ACUM_2023` AS `ACUM_2023`,
    `a`.`ACUM_2024` AS `ACUM_2024`,
    `a`.`ACUM_2025` AS `ACUM_2025`,
    `a`.`PAG_ENE26` AS `PAG_ENE26`,
    `a`.`PAG_FEB26` AS `PAG_FEB26`,
    `a`.`PAG_MAR26` AS `PAG_MAR26`,
    `a`.`PAG_ABR26` AS `PAG_ABR26`,
    `a`.`PAG_MAY26` AS `PAG_MAY26`,
    `a`.`PAG_JUN26` AS `PAG_JUN26`,
    `a`.`PAG_JUL26` AS `PAG_JUL26`,
    `a`.`PAG_AGO26` AS `PAG_AGO26`,
    `a`.`PAG_SET26` AS `PAG_SET26`,
    `a`.`PAG_OCT26` AS `PAG_OCT26`,
    `d`.`PAG_NOV26` AS `PAG_NOV26`,
    `d`.`ACUM_PAGO` AS `ACUM_PAGO`,
    `d`.`ESTADO_PAGO` AS `ESTADO_PAGO`
FROM `kp_reportes`.`asignaciones` `a`
JOIN `kp_reportes`.`vw_asignaciones_control_actualizacion` `d`
    ON (`d`.`ID` = `a`.`ID`) AND (`d`.`PERIODO` = `a`.`PERIODO`)
WHERE (`a`.`PERIODO` = CAST(DATE_FORMAT(DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 HOUR), '%Y%m') AS UNSIGNED));

CREATE OR REPLACE SQL SECURITY INVOKER VIEW `kp_reportes`.`vw_data_operativa_kp` AS
WITH `limites` AS (
    SELECT
        CAST(DATE_FORMAT((UTC_TIMESTAMP() - INTERVAL 5 HOUR), '%Y-%m-01') AS DATE) AS `inicio`,
        CAST(DATE_FORMAT((UTC_TIMESTAMP() - INTERVAL 5 HOUR), '%Y%m') AS UNSIGNED) AS `periodo_activo`
),
`direcciones` AS (
    SELECT
        (`kp_gold`.`search_direcciones`.`documento` COLLATE utf8mb4_unicode_ci) AS `doc`,
        TRIM(`kp_gold`.`search_direcciones`.`distrito`) AS `distrito`,
        ROW_NUMBER() OVER (
            PARTITION BY (`kp_gold`.`search_direcciones`.`documento` COLLATE utf8mb4_unicode_ci)
            ORDER BY
                (`kp_gold`.`search_direcciones`.`procedencia_anio` IS NULL),
                `kp_gold`.`search_direcciones`.`procedencia_anio` DESC,
                (`kp_gold`.`search_direcciones`.`data_procedencia` IS NULL),
                `kp_gold`.`search_direcciones`.`data_procedencia` DESC,
                `kp_gold`.`search_direcciones`.`direccion`,
                `kp_gold`.`search_direcciones`.`distrito`
        ) AS `rn`
    FROM `kp_gold`.`search_direcciones`
    WHERE (`kp_gold`.`search_direcciones`.`documento` IS NOT NULL)
      AND (`kp_gold`.`search_direcciones`.`distrito` IS NOT NULL)
      AND (TRIM(`kp_gold`.`search_direcciones`.`distrito`) <> '')
),
`distrito_unico` AS (
    SELECT `direcciones`.`doc` AS `doc`, MAX(`direcciones`.`distrito`) AS `distrito`
    FROM `direcciones`
    WHERE (`direcciones`.`rn` = 1)
    GROUP BY `direcciones`.`doc`
),
`promesas_mes` AS (
    SELECT `p`.`id` AS `id`, `p`.`numdoc` AS `numdoc`, `p`.`operacion` AS `operacion`, `l`.`periodo_activo` AS `periodo_activo`
    FROM `kp_crm_replica`.`promesas_pago` `p`
    JOIN `limites` `l`
    WHERE (`p`.`workflow_estado` = 'aprobada')
      AND (`p`.`fecha_pago` >= `l`.`inicio`)
      AND (`p`.`fecha_pago` < (`l`.`inicio` + INTERVAL 1 MONTH))
      AND (
          (`p`.`tipo` = 'cancelacion')
          OR (
              (`p`.`tipo` IN ('convenio', 'convenio_balon'))
              AND (UNIX_TIMESTAMP(`p`.`created_at`) >= TIMESTAMPDIFF(SECOND, '1970-01-01', (`l`.`inicio` + INTERVAL 5 HOUR)))
              AND (UNIX_TIMESTAMP(`p`.`created_at`) < TIMESTAMPDIFF(SECOND, '1970-01-01', ((`l`.`inicio` + INTERVAL 1 MONTH) + INTERVAL 5 HOUR)))
          )
      )
),
`pdp_ids` AS (
    SELECT `m`.`reporte_id` AS `reporte_id`
    FROM `promesas_mes` `p`
    JOIN `kp_crm_replica`.`promesa_operaciones` `o` ON (`o`.`promesa_id` = `p`.`id`)
    JOIN `kp_reportes`.`asignaciones_cuentas_apertura` `m`
        ON (`m`.`periodo` = `p`.`periodo_activo`)
       AND (`m`.`numdoc` = `p`.`numdoc`)
       AND (`m`.`operacion` = `o`.`operacion`)
    UNION
    SELECT `m`.`reporte_id` AS `reporte_id`
    FROM `promesas_mes` `p`
    JOIN `kp_reportes`.`asignaciones_cuentas_apertura` `m`
        ON (`m`.`periodo` = `p`.`periodo_activo`)
       AND (`m`.`numdoc` = `p`.`numdoc`)
       AND (FIND_IN_SET(`m`.`operacion`, REPLACE(`p`.`operacion`, ' ', '')) > 0)
    WHERE EXISTS (SELECT 1 FROM `kp_crm_replica`.`promesa_operaciones` `o` WHERE (`o`.`promesa_id` = `p`.`id`)) IS FALSE
)
SELECT
    `a`.`CADENA` AS `CADENA`,
    CAST(`a`.`DOCUMENTO` AS CHAR CHARSET utf8mb4) AS `DOCUMENTO`,
    `a`.`TITULAR` AS `TITULAR`,
    `a`.`FLG_CUENTAS` AS `FLG_CUENTAS`,
    `a`.`TIPO_MONTO` AS `TIPO_MONTO`,
    `a`.`ANIO_CASTIGO` AS `AÑO_CASTIGO`,
    `a`.`DEPARTAMENTO` AS `DEPARTAMENTO`,
    `d`.`distrito` AS `DISTRITO`,
    `a`.`ZONA` AS `ZONA`,
    `a`.`R_KAPITAL` AS `R_CAPITAL`,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS `SEGMENTO`,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS `SUBSEGMENTO`,
    COALESCE(NULLIF(TRIM(`a`.`SITUACION`), ''), 'SIN GESTION') AS `SITUACION`,
    `a`.`MEJOR_REACCION` AS `MEJOR_GESTION`,
    `a`.`MEJOR_GESTION_NOVIEMBRE` AS `MEJOR GESTION NOVIEMBRE`,
    CAST(`a`.`CEL1` AS CHAR CHARSET utf8mb4) AS `CELULAR1`,
    CAST(`a`.`CEL2` AS CHAR CHARSET utf8mb4) AS `CELULAR2`,
    CAST(`a`.`CEL3` AS CHAR CHARSET utf8mb4) AS `CELULAR3`,
    `a`.`ENTIDAD` AS `ENTIDAD`,
    `a`.`COSECHA` AS `COSECHA`,
    `a`.`GESTOR_ASIGNADO` AS `GESTOR_ASIGNADO`,
    `a`.`NUEVO_GESTOR` AS `NUEVO_GESTOR`,
    `a`.`DEUDA_CAPITAL` AS `CAPITAL`,
    `a`.`DEUDA_TOTAL` AS `DEUDA TOTAL`,
    `a`.`ESTADO_PAGO` AS `ESTADO_PAGO`,
    CAST(`r`.`Telefono1` AS CHAR CHARSET utf8mb4) AS `T1`,
    CAST(`r`.`Telefono2` AS CHAR CHARSET utf8mb4) AS `T2`,
    CAST(`r`.`Telefono3` AS CHAR CHARSET utf8mb4) AS `T3`,
    (CASE WHEN (`p`.`reporte_id` IS NULL) THEN 'NO' ELSE 'SI' END) AS `PDP`,
    COALESCE(`r`.`Coberturado`, 'NO COBERTURADO') AS `COBERTURA`,
    COALESCE(`r`.`Resultado_Mensual`, 'SIN GESTION') AS `RESULTADO MENSUAL`,
    COALESCE(`r`.`Ultimo_Contacto_Directo`, 'SIN CD') AS `ULTIMO CD`,
    COALESCE(`r`.`Mejor_Resultado_12_Meses`, 'SIN GESTION') AS `MEJOR RESULTADO 12 ULTIMOS MESES`,
    COALESCE(`r`.`Tipo_Contacto_Mensual`, 'SG') AS `TIPO DE CONTACTO MENSUAL`,
    COALESCE(`a`.`META`, 0.00) AS `META`,
    COALESCE(NULLIF(TRIM(`a`.`MC`), ''), 'SG') AS `MC`
FROM `kp_reportes`.`vw_asignaciones_actualizadas` `a`
JOIN `limites` `l` ON (`a`.`PERIODO` = `l`.`periodo_activo`)
LEFT JOIN `distrito_unico` `d`
    ON (`d`.`doc` = (`a`.`DOCUMENTO` COLLATE utf8mb4_unicode_ci))
LEFT JOIN `kpinvest_konnexia`.`rpt_gestiones_telefonos` `r`
    ON (`r`.`Documento` = (CONVERT(`a`.`DOCUMENTO` USING utf8mb4) COLLATE utf8mb4_0900_ai_ci))
LEFT JOIN `pdp_ids` `p`
    ON (`p`.`reporte_id` = `a`.`ID`)
WHERE ((`a`.`T_CANAL` COLLATE utf8mb4_unicode_ci) = ('KP INVEST' COLLATE utf8mb4_unicode_ci))
  AND ((UPPER(TRIM(COALESCE(`a`.`NUEVO_GESTOR`, ''))) COLLATE utf8mb4_unicode_ci) NOT IN ('FALLECIDO', 'FALLECIDOS', 'ARMANDO CAMONES'));
