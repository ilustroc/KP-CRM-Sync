use crate::cdc::contract::{CdcAction, CdcRecord};
use crate::error::{DatabaseError, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{MySql, MySqlPool, Row, Transaction};
use uuid::Uuid;

pub struct AuditLogger;

impl AuditLogger {
    /// Inicia el registro de una nueva ejecución en crm_sync_runs
    pub async fn start_run(
        pool: &MySqlPool,
        run_id: Uuid,
        modo: &str,
        is_dry_run: bool,
    ) -> Result<()> {
        let insert_sql = "INSERT INTO kp_control.crm_sync_runs \
             (run_id, modo, estado, is_dry_run, started_at_utc, created_at) \
             VALUES (?, ?, 'running', ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))";

        sqlx::query(insert_sql)
            .bind(run_id.to_string())
            .bind(modo)
            .bind(is_dry_run)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_runs".into(),
                source: e,
            })?;

        Ok(())
    }

    /// Finaliza el registro de la ejecución
    #[allow(clippy::too_many_arguments)]
    pub async fn finish_run(
        pool: &MySqlPool,
        run_id: Uuid,
        status: &str,
        leidos: u32,
        inserts: u32,
        updates: u32,
        deletes: u32,
        sin_cambio: u32,
        error_msg: Option<&str>,
        detalles: Option<Value>,
    ) -> Result<()> {
        let update_sql = "UPDATE kp_control.crm_sync_runs \
             SET estado = ?, \
                 finished_at_utc = UTC_TIMESTAMP(6), \
                 duracion_ms = TIMESTAMPDIFF(MICROSECOND, started_at_utc, UTC_TIMESTAMP(6)) / 1000, \
                 cambios_leidos = ?, \
                 cambios_insert = ?, \
                 cambios_update = ?, \
                 cambios_delete = ?, \
                 cambios_sin_cambio = ?, \
                 error_mensaje = ?, \
                 detalles_json = ? \
             WHERE run_id = ?";

        sqlx::query(update_sql)
            .bind(status)
            .bind(leidos)
            .bind(inserts)
            .bind(updates)
            .bind(deletes)
            .bind(sin_cambio)
            .bind(error_msg)
            .bind(detalles)
            .bind(run_id.to_string())
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_runs".into(),
                source: e,
            })?;

        Ok(())
    }

    /// Registra un cambio detectado en crm_sync_cambios dentro de la transacción activa
    /// Maneja de forma explícita cambios repetidos de la misma fila dentro de un mismo run
    /// mediante ON DUPLICATE KEY UPDATE sin violar la restricción UNIQUE(run_id, tabla, fila_id).
    pub async fn log_change<'a>(
        tx: &mut Transaction<'a, MySql>,
        run_id: Uuid,
        table: &str,
        fila_id: u64,
        action: CdcAction,
        alcance_ant: Option<&Value>,
        alcance_nue: Option<&Value>,
    ) -> Result<()> {
        let insert_sql = "INSERT INTO kp_control.crm_sync_cambios \
             (run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc) \
             VALUES (?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6)) \
             ON DUPLICATE KEY UPDATE \
                 accion = VALUES(accion), \
                 alcance_nuevo = VALUES(alcance_nuevo), \
                 fecha_utc = VALUES(fecha_utc)";

        sqlx::query(insert_sql)
            .bind(run_id.to_string())
            .bind(table)
            .bind(fila_id.to_string())
            .bind(action.as_str())
            .bind(alcance_ant)
            .bind(alcance_nue)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_cambios".into(),
                source: e,
            })?;

        Ok(())
    }

    /// Registra la revisión CDC en la tabla de idempotencia dentro de la transacción activa
    /// La identidad incluye el origen, la época, la tabla y la revisión.
    pub async fn log_cdc_revision<'a>(
        tx: &mut Transaction<'a, MySql>,
        origen: &str,
        epoch: &str,
        record: &CdcRecord,
        action: CdcAction,
        run_id: Uuid,
    ) -> Result<()> {
        let insert_sql = "INSERT INTO kp_control.crm_sync_cdc_revisions \
             (origen, epoch, tabla, fila_id, revision, accion, applied_run_id, source_ts_utc, applied_at_utc, confirmed_to_source) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6), 0) \
             ON DUPLICATE KEY UPDATE \
                 applied_run_id = VALUES(applied_run_id), \
                 applied_at_utc = VALUES(applied_at_utc)";

        sqlx::query(insert_sql)
            .bind(origen)
            .bind(epoch)
            .bind(&record.tabla)
            .bind(record.fila_id)
            .bind(&record.revision)
            .bind(action.as_str())
            .bind(run_id.to_string())
            .bind(record.fecha_utc)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_cdc_revisions".into(),
                source: e,
            })?;

        Ok(())
    }

    /// Verifica si una revisión CDC ya fue aplicada previamente (Idempotencia persistente)
    pub async fn is_revision_applied(
        pool: &MySqlPool,
        tabla: &str,
        revision: &str,
    ) -> Result<bool> {
        let query_sql = "SELECT COUNT(*) AS cnt FROM kp_control.crm_sync_cdc_revisions \
             WHERE tabla = ? AND revision = ?";

        let row = sqlx::query(query_sql)
            .bind(tabla)
            .bind(revision)
            .fetch_one(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_cdc_revisions".into(),
                source: e,
            })?;

        let cnt: i64 = row.try_get("cnt").unwrap_or(0);
        Ok(cnt > 0)
    }

    /// Marca una revisión como confirmada en origen tras el ACK exitoso
    pub async fn mark_revision_confirmed(
        pool: &MySqlPool,
        tabla: &str,
        fila_id: u64,
        revision: &str,
    ) -> Result<()> {
        let update_sql = "UPDATE kp_control.crm_sync_cdc_revisions \
             SET confirmed_to_source = 1, confirmed_at_utc = UTC_TIMESTAMP(6) \
             WHERE tabla = ? AND fila_id = ? AND revision = ?";

        sqlx::query(update_sql)
            .bind(tabla)
            .bind(fila_id)
            .bind(revision)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_cdc_revisions".into(),
                source: e,
            })?;

        Ok(())
    }

    /// Obtiene las revisiones aplicadas en destino pero aún no confirmadas en origen
    pub async fn get_unconfirmed_revisions(
        pool: &MySqlPool,
        epoch: &str,
    ) -> Result<Vec<CdcRecord>> {
        let query_sql = "SELECT tabla, fila_id, revision, source_ts_utc \
             FROM kp_control.crm_sync_cdc_revisions \
             WHERE confirmed_to_source = 0 AND epoch = ? \
             ORDER BY id ASC LIMIT 500";

        let rows = sqlx::query(query_sql)
            .bind(epoch)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_cdc_revisions".into(),
                source: e,
            })?;

        let mut result = Vec::with_capacity(rows.len());
        for row in rows {
            let tabla = crate::database::DatabaseService::decode_str_or_bytes(&row, "tabla");
            let fila_id: u64 = row
                .try_get::<u64, _>("fila_id")
                .or_else(|_| row.try_get::<i64, _>("fila_id").map(|v| v as u64))
                .unwrap_or(0);
            let revision = crate::database::DatabaseService::decode_str_or_bytes(&row, "revision");
            let fecha_utc: DateTime<Utc> = row
                .try_get::<DateTime<Utc>, _>("source_ts_utc")
                .unwrap_or_else(|_| Utc::now());

            result.push(CdcRecord {
                tabla,
                fila_id,
                revision,
                fecha_utc,
            });
        }

        Ok(result)
    }

    /// Obtiene la época validada persistentemente en el VPS
    pub async fn get_local_epoch(pool: &MySqlPool) -> Result<Option<String>> {
        let query_sql = "SELECT epoch FROM kp_control.crm_sync_state_local WHERE id = 1";
        let row = sqlx::query(query_sql).fetch_optional(pool).await;

        match row {
            Ok(Some(r)) => {
                let epoch = crate::database::DatabaseService::decode_str_or_bytes(&r, "epoch");
                Ok(Some(epoch))
            }
            Ok(None) => Ok(None),
            Err(e) => {
                // Si la tabla aún no existe, devuelve None para ser creada por migraciones/init
                tracing::debug!(error = ?e, "No se pudo leer crm_sync_state_local (posiblemente inicialización)");
                Ok(None)
            }
        }
    }

    /// Actualiza la época validada localmente en el VPS
    pub async fn set_local_epoch(
        pool: &MySqlPool,
        epoch: &str,
        baseline_run_id: Option<&str>,
        notes: Option<&str>,
    ) -> Result<()> {
        let insert_sql = "INSERT INTO kp_control.crm_sync_state_local \
             (id, epoch, baseline_run_id, validated_at_utc, notes) \
             VALUES (1, ?, ?, UTC_TIMESTAMP(6), ?) \
             ON DUPLICATE KEY UPDATE \
                 epoch = VALUES(epoch), \
                 baseline_run_id = VALUES(baseline_run_id), \
                 validated_at_utc = VALUES(validated_at_utc), \
                 notes = VALUES(notes)";

        sqlx::query(insert_sql)
            .bind(epoch)
            .bind(baseline_run_id)
            .bind(notes)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_state_local".into(),
                source: e,
            })?;

        Ok(())
    }
}
