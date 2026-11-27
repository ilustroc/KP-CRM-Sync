-- ============================================================================
-- Contrato provisional CDC en MariaDB Hostinger: crm_sync_dirty
-- ============================================================================

CREATE TABLE IF NOT EXISTS `crm_sync_dirty` (
  `id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  `tabla` VARCHAR(64) NOT NULL,
  `fila_id` VARCHAR(64) NOT NULL,
  `accion` ENUM('INSERT', 'UPDATE', 'DELETE') NOT NULL,
  `revision_id` VARCHAR(64) NOT NULL,
  `created_at_utc` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  KEY `idx_tabla_id` (`tabla`, `id`),
  KEY `idx_created` (`created_at_utc`),
  UNIQUE KEY `unique_revision` (`tabla`, `revision_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Triggers de ejemplo para captura CDC en origen (simulación o piloto en Hostinger)
-- NOTA: El agente del CRM Laravel implementará la captura definitiva.

DROP TRIGGER IF EXISTS trg_asignar_clientes_cdc_insert;
DELIMITER $$
CREATE TRIGGER trg_asignar_clientes_cdc_insert
AFTER INSERT ON `asignar_clientes`
FOR EACH ROW
BEGIN
  INSERT INTO `crm_sync_dirty` (`tabla`, `fila_id`, `accion`, `revision_id`, `created_at_utc`)
  VALUES ('asignar_clientes', CAST(NEW.id AS CHAR), 'INSERT', UUID(), UTC_TIMESTAMP(6));
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS trg_asignar_clientes_cdc_update;
DELIMITER $$
CREATE TRIGGER trg_asignar_clientes_cdc_update
AFTER UPDATE ON `asignar_clientes`
FOR EACH ROW
BEGIN
  INSERT INTO `crm_sync_dirty` (`tabla`, `fila_id`, `accion`, `revision_id`, `created_at_utc`)
  VALUES ('asignar_clientes', CAST(NEW.id AS CHAR), 'UPDATE', UUID(), UTC_TIMESTAMP(6));
END$$
DELIMITER ;

DROP TRIGGER IF EXISTS trg_asignar_clientes_cdc_delete;
DELIMITER $$
CREATE TRIGGER trg_asignar_clientes_cdc_delete
AFTER DELETE ON `asignar_clientes`
FOR EACH ROW
BEGIN
  INSERT INTO `crm_sync_dirty` (`tabla`, `fila_id`, `accion`, `revision_id`, `created_at_utc`)
  VALUES ('asignar_clientes', CAST(OLD.id AS CHAR), 'DELETE', UUID(), UTC_TIMESTAMP(6));
END$$
DELIMITER ;
