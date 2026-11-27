-- ============================================================================
-- Base de datos kp_reportes: Asignaciones y Procedimiento sp_refresh_nuevo_gestor
-- ============================================================================

CREATE DATABASE IF NOT EXISTS kp_reportes
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE kp_reportes;

CREATE TABLE IF NOT EXISTS kp_reportes.asignaciones (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  periodo INT UNSIGNED NOT NULL DEFAULT 202611,
  cliente_cuenta_id BIGINT UNSIGNED NULL,
  numdoc VARCHAR(30) NOT NULL,
  operacion VARCHAR(50) NOT NULL,
  entidad VARCHAR(120) NULL,
  cosecha VARCHAR(120) NULL,
  GESTOR_ASIGNADO VARCHAR(150) NOT NULL DEFAULT 'SIN ASIGNAR',
  NUEVO_GESTOR VARCHAR(150) NULL,
  estado_asignacion VARCHAR(50) NOT NULL DEFAULT 'ACTIVO',
  es_ambiguo TINYINT(1) NOT NULL DEFAULT 0,
  updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  KEY idx_asig_periodo (periodo),
  KEY idx_asig_numdoc_op (numdoc, operacion),
  KEY idx_asig_cc_id (cliente_cuenta_id),
  KEY idx_asig_cosecha (cosecha)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Procedimiento almacenado para refrescar NUEVO_GESTOR
-- p_periodo: Periodo a refrescar (ej. 202611)
-- p_apply: 0 = simulación (dry-run), 1 = aplicar cambios
DROP PROCEDURE IF EXISTS kp_reportes.sp_refresh_nuevo_gestor;

DELIMITER $$

CREATE PROCEDURE kp_reportes.sp_refresh_nuevo_gestor(
  IN p_periodo INT UNSIGNED,
  IN p_apply TINYINT(1)
)
proc_label: BEGIN
  -- Protección explícita de periodos habilitados
  IF p_periodo != 202611 THEN
    SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'Periodo no habilitado para actualización de gestores';
  END IF;

  -- Tabla temporal para calcular el nuevo gestor vigente sin tocar GESTOR_ASIGNADO
  CREATE TEMPORARY TABLE IF NOT EXISTS tmp_calculo_gestores (
    numdoc VARCHAR(30),
    operacion VARCHAR(50),
    gestor_vigente VARCHAR(150),
    es_ambiguo TINYINT(1),
    PRIMARY KEY (numdoc, operacion)
  ) ENGINE=MEMORY;

  TRUNCATE TABLE tmp_calculo_gestores;

  -- Regla de exclusión y consolidación
  -- Excluye: Cancelados, Consorcio De Abogados Del Perú, Recupera Asociados
  -- Sembrando no forma parte de la operación activa
  INSERT INTO tmp_calculo_gestores (numdoc, operacion, gestor_vigente, es_ambiguo)
  SELECT 
    ac.numdoc,
    ac.operacion,
    ac.name AS gestor_vigente,
    0 AS es_ambiguo
  FROM kp_crm_replica.asignar_clientes ac
  WHERE ac.name NOT IN ('Cancelados', 'Consorcio De Abogados Del Perú', 'Recupera Asociados')
    AND ac.name NOT LIKE '%Sembrando%';

  IF p_apply = 1 THEN
    -- Actualizar exclusivamente NUEVO_GESTOR sin alterar GESTOR_ASIGNADO
    UPDATE kp_reportes.asignaciones a
    INNER JOIN tmp_calculo_gestores t
      ON a.numdoc = t.numdoc AND a.operacion = t.operacion
    SET a.NUEVO_GESTOR = t.gestor_vigente,
        a.es_ambiguo = t.es_ambiguo,
        a.updated_at = NOW(6)
    WHERE a.periodo = p_periodo
      AND (a.NUEVO_GESTOR IS NULL OR a.NUEVO_GESTOR != t.gestor_vigente);

    SELECT ROW_COUNT() AS filas_actualizadas, 'APPLY' AS modo;
  ELSE
    -- Modo simulación: solo contar diferencias
    SELECT COUNT(*) AS filas_a_modificar, 'SIMULACION' AS modo
    FROM kp_reportes.asignaciones a
    INNER JOIN tmp_calculo_gestores t
      ON a.numdoc = t.numdoc AND a.operacion = t.operacion
    WHERE a.periodo = p_periodo
      AND (a.NUEVO_GESTOR IS NULL OR a.NUEVO_GESTOR != t.gestor_vigente);
  END IF;

  DROP TEMPORARY TABLE IF EXISTS tmp_calculo_gestores;
END$$

DELIMITER ;
