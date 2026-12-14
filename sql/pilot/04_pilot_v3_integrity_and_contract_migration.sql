-- KP CRM Sync V3 pilot-only migration.  Run once manually on the VPS after a
-- backup; it never drops or recreates either pilot schema.
USE kp_crm_replica_v3_test;

-- Match the source projection exactly where the old pilot was narrower.
ALTER TABLE asignar_clientes
  MODIFY COLUMN name VARCHAR(150) NULL DEFAULT NULL,
  MODIFY COLUMN numdoc VARCHAR(30) NOT NULL,
  MODIFY COLUMN operacion VARCHAR(50) NOT NULL,
  MODIFY COLUMN motivo TEXT NULL,
  MODIFY COLUMN estado ENUM('pendiente','aprobada','rechazada') NOT NULL DEFAULT 'aprobada',
  MODIFY COLUMN origen VARCHAR(30) NOT NULL DEFAULT 'carga_masiva';

USE kp_control_v3_test;
-- NO_OP is a consumed CDC revision, not a crm_sync_cambios business mutation.
ALTER TABLE crm_sync_cdc_revisions
  MODIFY COLUMN accion ENUM('INSERT','UPDATE','DELETE','NO_OP') NOT NULL;

-- Mark stale runs left by SIGKILL/OOM/reboot.  The engine also runs this query
-- on startup; 30 minutes is deliberately longer than the configured normal job.
UPDATE crm_sync_runs
   SET estado = 'failed',
       finished_at_utc = UTC_TIMESTAMP(6),
       duracion_ms = TIMESTAMPDIFF(MICROSECOND, started_at_utc, UTC_TIMESTAMP(6)) / 1000,
       error_mensaje = COALESCE(error_mensaje, 'abandoned: stale running run recovered')
 WHERE estado = 'running'
   AND started_at_utc < UTC_TIMESTAMP(6) - INTERVAL 30 MINUTE;
