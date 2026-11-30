-- ============================================================================
-- KP CRM Sync V3 - Piloto Control y Auditoría
-- Base de datos: kp_control_v3_test
-- Aislamiento estricto: no crea ni modifica kp_control de producción
-- ============================================================================

CREATE DATABASE IF NOT EXISTS kp_control_v3_test
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE kp_control_v3_test;

-- 1. crm_sync_cambios
CREATE TABLE IF NOT EXISTS kp_control_v3_test.crm_sync_cambios (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  run_id CHAR(36) NOT NULL,
  tabla VARCHAR(64) NOT NULL,
  fila_id VARCHAR(64) NOT NULL,
  accion ENUM('INSERT', 'UPDATE', 'DELETE') NOT NULL,
  alcance_anterior JSON DEFAULT NULL,
  alcance_nuevo JSON DEFAULT NULL,
  fecha_utc DATETIME(6) NOT NULL,
  UNIQUE KEY unique_run_tabla_fila (run_id, tabla, fila_id),
  KEY idx_fecha (fecha_utc),
  KEY idx_tabla_fila (tabla, fila_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. crm_sync_runs
CREATE TABLE IF NOT EXISTS kp_control_v3_test.crm_sync_runs (
  run_id CHAR(36) PRIMARY KEY,
  modo VARCHAR(32) NOT NULL,
  estado ENUM('running', 'success', 'partial', 'failed') NOT NULL DEFAULT 'running',
  is_dry_run TINYINT(1) NOT NULL DEFAULT 0,
  started_at_utc DATETIME(6) NOT NULL,
  finished_at_utc DATETIME(6) NULL,
  duracion_ms BIGINT UNSIGNED NULL,
  cambios_leidos INT UNSIGNED NOT NULL DEFAULT 0,
  cambios_insert INT UNSIGNED NOT NULL DEFAULT 0,
  cambios_update INT UNSIGNED NOT NULL DEFAULT 0,
  cambios_delete INT UNSIGNED NOT NULL DEFAULT 0,
  cambios_sin_cambio INT UNSIGNED NOT NULL DEFAULT 0,
  error_mensaje TEXT NULL,
  detalles_json JSON NULL,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  KEY idx_runs_started (started_at_utc),
  KEY idx_runs_estado (estado)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. crm_sync_cdc_revisions (idempotencia y ACK)
CREATE TABLE IF NOT EXISTS kp_control_v3_test.crm_sync_cdc_revisions (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  origen VARCHAR(64) NOT NULL DEFAULT 'u480021566_prueba',
  epoch CHAR(36) NOT NULL,
  tabla VARCHAR(64) NOT NULL,
  fila_id BIGINT UNSIGNED NOT NULL,
  revision CHAR(36) NOT NULL,
  accion ENUM('INSERT', 'UPDATE', 'DELETE', 'NO_OP') NOT NULL,
  applied_run_id CHAR(36) NOT NULL,
  source_ts_utc DATETIME(6) NULL,
  applied_at_utc DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  confirmed_to_source TINYINT(1) NOT NULL DEFAULT 0,
  ack_status VARCHAR(32) NOT NULL DEFAULT 'pending',
  confirmed_at_utc DATETIME(6) NULL,
  UNIQUE KEY unique_origen_epoch_tabla_rev (origen, epoch, tabla, revision),
  KEY idx_unconfirmed (confirmed_to_source, id),
  KEY idx_tabla_fila (tabla, fila_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. crm_sync_reportes_pendientes
CREATE TABLE IF NOT EXISTS kp_control_v3_test.crm_sync_reportes_pendientes (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  run_id CHAR(36) NOT NULL,
  reporte_codigo VARCHAR(64) NOT NULL DEFAULT 'sp_refresh_nuevo_gestor',
  periodo INT UNSIGNED NOT NULL DEFAULT 202611,
  estado ENUM('pending', 'in_progress', 'completed', 'failed', 'period_not_enabled', 'deferred') NOT NULL DEFAULT 'pending',
  intentos INT UNSIGNED NOT NULL DEFAULT 0,
  ultimo_error TEXT NULL,
  metadatos_alcance JSON NULL,
  created_at_utc DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  updated_at_utc DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  completed_at_utc DATETIME(6) NULL,
  KEY idx_pending (estado, reporte_codigo, periodo)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. crm_sync_locks
CREATE TABLE IF NOT EXISTS kp_control_v3_test.crm_sync_locks (
  lock_name VARCHAR(64) PRIMARY KEY,
  owner_run_id CHAR(36) NOT NULL,
  acquired_at_utc DATETIME(6) NOT NULL,
  heartbeat_at_utc DATETIME(6) NOT NULL,
  hostname VARCHAR(128) NULL,
  pid INT UNSIGNED NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 6. crm_sync_state_local
CREATE TABLE IF NOT EXISTS kp_control_v3_test.crm_sync_state_local (
  id TINYINT UNSIGNED NOT NULL PRIMARY KEY,
  epoch CHAR(36) NOT NULL,
  baseline_run_id CHAR(36) NULL,
  validated_at_utc DATETIME(6) NOT NULL,
  notes VARCHAR(255) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
