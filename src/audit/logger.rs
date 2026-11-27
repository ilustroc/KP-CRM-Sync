use crate::cdc::contract::{CdcAction, CdcRecord};
use crate::error::{DatabaseError, Result};
use serde_json::Value;
use sqlx::{MySql, MySqlPool, Row, Transaction};
use uuid::Uuid;

pub struct AuditLogger;

impl AuditLogger {
    /// Inicia el registro de una ejecución en `kp_control.crm_sync_runs`
    pub async fn start_run(
        pool: &MySqlPool,
        run_id: Uuid,
        mode: &str,
        is_dry_run: bool,
    ) -> Result<()> {
        let insert_sql = "INSERT INTO kp_control.crm_sync_runs \
             (run_id, modo, estado, is_dry_run, started_at_utc, created_at) \
             VALUES (?, ?, 'running', ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))";

        sqlx::query(insert_sql)
            .bind(run_id.to_string())
            .bind(mode)
            .bind(if is_dry_run { 1 } else { 0 })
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

    /// Registra el cambio en la tabla histórica auditada `kp_control.crm_sync_cambios` dentro de la transacción activa
    pub async fn log_change<'a>(
        tx: &mut Transaction<'a, MySql>,
        run_id: Uuid,
        table: &str,
        row_id: &str,
        action: CdcAction,
        alcance_ant: Option<&Value>,
        alcance_nue: Option<&Value>,
    ) -> Result<()> {
        // La tabla crm_sync_cambios tiene UNIQUE KEY (run_id, tabla, fila_id)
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
            .bind(row_id)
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
    pub async fn log_cdc_revision<'a>(
        tx: &mut Transaction<'a, MySql>,
        record: &CdcRecord,
        run_id: Uuid,
    ) -> Result<()> {
        let insert_sql = "INSERT INTO kp_control.crm_sync_cdc_revisions \
             (tabla, fila_id, revision_id, accion, applied_run_id, source_ts_utc, applied_at_utc, confirmed_to_source) \
             VALUES (?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6), 0) \
             ON DUPLICATE KEY UPDATE \
                 applied_run_id = VALUES(applied_run_id), \
                 applied_at_utc = VALUES(applied_at_utc)";

        sqlx::query(insert_sql)
            .bind(&record.table)
            .bind(&record.row_id)
            .bind(&record.revision_id)
            .bind(record.action.as_str())
            .bind(run_id.to_string())
            .bind(record.created_at_utc)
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
        table: &str,
        revision_id: &str,
    ) -> Result<bool> {
        let query_sql = "SELECT COUNT(*) AS cnt FROM kp_control.crm_sync_cdc_revisions \
             WHERE tabla = ? AND revision_id = ?";

        let row = sqlx::query(query_sql)
            .bind(table)
            .bind(revision_id)
            .fetch_one(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_cdc_revisions".into(),
                source: e,
            })?;

        let cnt: i64 = row.try_get("cnt").unwrap_or(0);
        Ok(cnt > 0)
    }

    /// Marca las revisiones como confirmadas en origen
    pub async fn mark_revisions_confirmed(pool: &MySqlPool, records: &[CdcRecord]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }

        let update_sql = "UPDATE kp_control.crm_sync_cdc_revisions \
             SET confirmed_to_source = 1, confirmed_at_utc = UTC_TIMESTAMP(6) \
             WHERE tabla = ? AND revision_id = ?";

        for record in records {
            let _ = sqlx::query(update_sql)
                .bind(&record.table)
                .bind(&record.revision_id)
                .execute(pool)
                .await;
        }

        Ok(())
    }

    /// Obtiene revisiones aplicadas en destino pero aún no confirmadas en origen (para recuperación ante caídas)
    pub async fn get_unconfirmed_revisions(
        pool: &MySqlPool,
    ) -> Result<Vec<(String, String, String)>> {
        let query_sql = "SELECT tabla, fila_id, revision_id \
             FROM kp_control.crm_sync_cdc_revisions \
             WHERE confirmed_to_source = 0 \
             ORDER BY id ASC LIMIT 1000";

        let rows = sqlx::query(query_sql).fetch_all(pool).await.map_err(|e| {
            DatabaseError::QueryFailed {
                target: "kp_control.crm_sync_cdc_revisions".into(),
                source: e,
            }
        })?;

        let mut result = Vec::with_capacity(rows.len());
        for row in rows {
            let tabla: String = row.try_get("tabla").unwrap_or_default();
            let fila_id: String = row.try_get("fila_id").unwrap_or_default();
            let revision_id: String = row.try_get("revision_id").unwrap_or_default();
            result.push((tabla, fila_id, revision_id));
        }

        Ok(result)
    }
}
