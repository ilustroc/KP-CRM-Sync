-- ============================================================================
-- Contrato Definitivo CDC en MariaDB Hostinger: crm_sync_dirty, crm_sync_state y crm_sync_ack_v1
-- Basado en la implementación de Laravel: app/Services/Cdc/AssignmentCaptureSchema.php
-- ============================================================================

CREATE TABLE IF NOT EXISTS `crm_sync_dirty` (
  `tabla` varchar(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `fila_id` bigint(20) UNSIGNED NOT NULL,
  `revision` char(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `fecha_utc` datetime(6) NOT NULL,
  PRIMARY KEY (`tabla`, `fila_id`),
  UNIQUE KEY `crm_sync_revision` (`revision`),
  KEY `crm_sync_poll` (`fecha_utc`, `tabla`, `fila_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `crm_sync_state` (
  `id` tinyint(3) UNSIGNED NOT NULL,
  `epoch` char(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `capture_active` tinyint(3) UNSIGNED NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Procedimiento oficial de confirmación condicional
DROP PROCEDURE IF EXISTS `crm_sync_ack_v1`;
DELIMITER $$
CREATE PROCEDURE `crm_sync_ack_v1`(
    IN p_epoch CHAR(36) CHARACTER SET ascii COLLATE ascii_bin,
    IN p_tabla VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
    IN p_fila_id BIGINT UNSIGNED,
    IN p_revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin
) MODIFIES SQL DATA SQL SECURITY DEFINER
BEGIN
    DELETE d FROM crm_sync_dirty d JOIN crm_sync_state s ON s.id = 1
    WHERE s.capture_active = 1 AND s.epoch = p_epoch
      AND d.tabla = p_tabla AND d.fila_id = p_fila_id AND d.revision = p_revision;
    SELECT ROW_COUNT() AS confirmed;
END$$
DELIMITER ;
