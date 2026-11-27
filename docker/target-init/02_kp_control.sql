-- ============================================================================
-- Base de datos kp_control: Auditoría, Idempotencia, Bloqueos y Reportes Pendientes
-- Compatible con MySQL 8.0 y MariaDB 10.4+
-- ============================================================================

CREATE DATABASE IF NOT EXISTS kp_control
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE kp_control;

-- 1. Tabla de auditoría existente y respetada: crm_sync_cambios
-- Contrato existente del VPS: run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc
CREATE TABLE IF NOT EXISTS kp_control.crm_sync_cambios (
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

-- 2. Historial de ejecuciones y trazabilidad: crm_sync_runs
CREATE TABLE IF NOT EXISTS kp_control.crm_sync_runs (
  run_id CHAR(36) PRIMARY KEY,
  modo VARCHAR(32) NOT NULL, -- 'cdc', 'reconcile', 'bootstrap', 'doctor'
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

-- 3. Clave persistente de idempotencia para revisiones CDC: crm_sync_cdc_revisions
-- Garantiza que un fallo entre el COMMIT en réplica y el ACK en Hostinger no duplique registros ni auditoría.
CREATE TABLE IF NOT EXISTS kp_control.crm_sync_cdc_revisions (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  tabla VARCHAR(64) NOT NULL,
  fila_id VARCHAR(64) NOT NULL,
  revision_id VARCHAR(64) NOT NULL,
  accion ENUM('INSERT', 'UPDATE', 'DELETE') NOT NULL,
  applied_run_id CHAR(36) NOT NULL,
  source_ts_utc DATETIME(6) NULL,
  applied_at_utc DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  confirmed_to_source TINYINT(1) NOT NULL DEFAULT 0,
  confirmed_at_utc DATETIME(6) NULL,
  UNIQUE KEY unique_tabla_revision (tabla, revision_id),
  KEY idx_unconfirmed (confirmed_to_source, id),
  KEY idx_tabla_fila (tabla, fila_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. Registro persistente de reportes pendientes: crm_sync_reportes_pendientes
-- Garantiza recuperación de reportes desfasados o fallidos aún sin nuevos cambios CDC.
CREATE TABLE IF NOT EXISTS kp_control.crm_sync_reportes_pendientes (
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  run_id CHAR(36) NOT NULL,
  reporte_codigo VARCHAR(64) NOT NULL DEFAULT 'sp_refresh_nuevo_gestor',
  periodo INT UNSIGNED NOT NULL DEFAULT 202611,
  estado ENUM('pending', 'in_progress', 'completed', 'failed') NOT NULL DEFAULT 'pending',
  intentos INT UNSIGNED NOT NULL DEFAULT 0,
  ultimo_error TEXT NULL,
  metadatos_alcance JSON NULL,
  created_at_utc DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  updated_at_utc DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  completed_at_utc DATETIME(6) NULL,
  KEY idx_pending (estado, reporte_codigo, periodo)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. Bloqueo distribuido de sincronización: crm_sync_locks
CREATE TABLE IF NOT EXISTS kp_control.crm_sync_locks (
  lock_name VARCHAR(64) PRIMARY KEY,
  owner_run_id CHAR(36) NOT NULL,
  acquired_at_utc DATETIME(6) NOT NULL,
  heartbeat_at_utc DATETIME(6) NOT NULL,
  hostname VARCHAR(128) NULL,
  pid INT UNSIGNED NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
