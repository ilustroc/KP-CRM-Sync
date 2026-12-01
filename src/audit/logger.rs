use crate::cdc::contract::{CdcAction, CdcRecord, CdcV3Record};
use crate::domain::key::{CdcKey, CdcKeyKind};
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result};
use chrono::{DateTime, NaiveDateTime, Utc};
use serde_json::Value;
use sqlx::{MySql, MySqlPool, Row, Transaction};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckResolution {
    Confirmed,
    Superseded,
    AlreadyAbsent,
    PendingEpochCheck,
    PendingRetry,
}

impl AckResolution {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Superseded => "superseded",
            Self::AlreadyAbsent => "already_absent",
            Self::PendingEpochCheck => "pending_epoch_check",
            Self::PendingRetry => "pending_retry",
        }
    }

    pub fn is_confirmed_to_source(&self) -> bool {
        matches!(
            self,
            Self::Confirmed | Self::Superseded | Self::AlreadyAbsent
        )
    }
}

pub struct AuditLogger;

impl AuditLogger {
    /// Read exact persisted identities in bounded sets before planning mutations.
    pub async fn applied_revisions(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
        records: &[CdcRecord],
    ) -> Result<std::collections::HashSet<(String, u64, String)>> {
        let mut applied = std::collections::HashSet::new();
        for chunk in records.chunks(500) {
            let _timing = crate::metrics::collector::StageTimer::start("records_dependencies", 1);
            let json = serde_json::Value::Array(chunk.iter().map(|r|
                serde_json::json!({"tabla":r.tabla,"fila_id":r.fila_id.to_string(),"revision":r.revision})
            ).collect()).to_string();
            let sql = format!(
                "SELECT r.tabla,r.fila_id,r.revision FROM `{control_db}`.crm_sync_cdc_revisions r
                JOIN JSON_TABLE(?, '$[*]' COLUMNS(tabla VARCHAR(64) PATH '$.tabla',
                fila_id BIGINT UNSIGNED PATH '$.fila_id',revision CHAR(36) PATH '$.revision')) j
                ON r.tabla=j.tabla AND r.fila_id=j.fila_id AND BINARY r.revision=BINARY j.revision
                WHERE r.origen=? AND BINARY r.epoch=BINARY ?"
            );
            for r in sqlx::query(&sql)
                .bind(json)
                .bind(origen)
                .bind(epoch)
                .fetch_all(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: "applied revision batch".into(),
                    source: e,
                })?
            {
                let id: u64 = r
                    .try_get("fila_id")
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: "applied revision ID".into(),
                        source: e,
                    })?;
                applied.insert((
                    crate::database::DatabaseService::decode_str_or_bytes(&r, "tabla"),
                    id,
                    crate::database::DatabaseService::decode_str_or_bytes(&r, "revision"),
                ));
            }
        }
        Ok(applied)
    }

    /// One atomic local update per bounded ACK response. Application identity,
    /// action and timestamp are immutable; an already resolved ACK is unchanged.
    pub async fn mark_batch_ack_resolution(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
        records: &[CdcRecord],
        resolutions: &[AckResolution],
    ) -> Result<()> {
        if records.len() != resolutions.len() || records.len() > 500 {
            return Err(crate::error::SyncAppError::Internal(
                "Invalid local ACK batch".into(),
            ));
        }
        if records.is_empty() {
            return Ok(());
        }
        let payload = serde_json::Value::Array(records.iter().zip(resolutions).map(|(r,s)|
            serde_json::json!({"tabla":r.tabla,"fila_id":r.fila_id.to_string(),"revision":r.revision,
                "status":s.as_str(),"resolved":s.is_confirmed_to_source() as u8})
        ).collect()).to_string();
        let sql = format!(
            "UPDATE `{control_db}`.crm_sync_cdc_revisions r JOIN JSON_TABLE(?, '$[*]' COLUMNS (
            tabla VARCHAR(64) PATH '$.tabla', fila_id BIGINT UNSIGNED PATH '$.fila_id',
            revision CHAR(36) PATH '$.revision', status VARCHAR(32) PATH '$.status',
            resolved INT PATH '$.resolved')) j
            ON r.tabla=j.tabla AND r.fila_id=j.fila_id AND BINARY r.revision=BINARY j.revision
            SET r.confirmed_to_source=j.resolved,r.ack_status=j.status,
                r.confirmed_at_utc=IF(j.resolved=1,UTC_TIMESTAMP(6),r.confirmed_at_utc)
            WHERE r.origen=? AND BINARY r.epoch=BINARY ? AND r.confirmed_to_source=0"
        );
        let _timing = crate::metrics::collector::StageTimer::start("local_ack_resolution", 1);
        sqlx::query(&sql)
            .bind(payload)
            .bind(origen)
            .bind(epoch)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "batch ACK local resolution".into(),
                source: e,
            })?;
        Ok(())
    }

    /// Close records left in `running` only after a conservative grace period.
    /// A process killed by OOM/SIGKILL cannot execute finish_run; this turns the
    /// next scheduled execution into the recovery point without touching a
    /// healthy overlapping run (the advisory lock still prevents overlap).
    pub async fn recover_abandoned_runs(
        pool: &MySqlPool,
        control_db: &str,
        source: &str,
    ) -> Result<u64> {
        let _timing = crate::metrics::collector::StageTimer::start("control", 1);
        let sql = format!(
            "UPDATE `{}`.`crm_sync_runs` SET estado='failed', finished_at_utc=UTC_TIMESTAMP(6), duracion_ms=TIMESTAMPDIFF(MICROSECOND, started_at_utc, UTC_TIMESTAMP(6))/1000, error_mensaje=COALESCE(error_mensaje, 'abandoned: stale running run recovered') WHERE estado='running' AND modo='cdc' AND JSON_UNQUOTE(JSON_EXTRACT(detalles_json,'$.source')) = ? AND started_at_utc < UTC_TIMESTAMP(6) - INTERVAL 30 MINUTE",
            control_db
        );
        Ok(sqlx::query(&sql)
            .bind(source)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_runs", control_db),
                source: e,
            })?
            .rows_affected())
    }
    /// Inicia el registro de una nueva ejecución en crm_sync_runs
    pub async fn start_run(
        pool: &MySqlPool,
        control_db: &str,
        run_id: Uuid,
        modo: &str,
        is_dry_run: bool,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("control", 1);
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_runs` \
             (run_id, modo, estado, is_dry_run, started_at_utc, created_at) \
             VALUES (?, ?, 'running', ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(run_id.to_string())
            .bind(modo)
            .bind(is_dry_run)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_runs", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Finaliza el registro de la ejecución
    #[allow(clippy::too_many_arguments)]
    pub async fn finish_run(
        pool: &MySqlPool,
        control_db: &str,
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
        let _timing = crate::metrics::collector::StageTimer::start("control", 1);
        let update_sql = format!(
            "UPDATE `{}`.`crm_sync_runs` \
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
             WHERE run_id = ?",
            control_db
        );

        sqlx::query(&update_sql)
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
                target: format!("{}.crm_sync_runs", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Registra un cambio detectado en crm_sync_cambios dentro de la transacción activa
    #[allow(clippy::too_many_arguments)]
    pub async fn log_change<'a>(
        tx: &mut Transaction<'a, MySql>,
        control_db: &str,
        run_id: Uuid,
        table: &str,
        fila_id: u64,
        action: CdcAction,
        alcance_ant: Option<&Value>,
        alcance_nue: Option<&Value>,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("audit", 1);
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_cambios` \
             (run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc) \
             VALUES (?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6)) \
             ON DUPLICATE KEY UPDATE \
                 accion = VALUES(accion), \
                 alcance_nuevo = VALUES(alcance_nuevo), \
                 fecha_utc = VALUES(fecha_utc)",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(run_id.to_string())
            .bind(table)
            .bind(fila_id.to_string())
            .bind(action.as_str())
            .bind(alcance_ant)
            .bind(alcance_nue)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cambios", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Registra la revisión CDC en la tabla de idempotencia dentro de la transacción activa
    /// La identidad incluye origen, epoch, tabla, fila_id y revision.
    pub async fn log_cdc_revision<'a>(
        tx: &mut Transaction<'a, MySql>,
        control_db: &str,
        origen: &str,
        epoch: &str,
        record: &CdcRecord,
        action: CdcAction,
        run_id: Uuid,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("audit", 1);
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_cdc_revisions` \
             (origen, epoch, tabla, fila_id, revision, accion, applied_run_id, source_ts_utc, applied_at_utc, confirmed_to_source, ack_status) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6), 0, 'pending') \
             ON DUPLICATE KEY UPDATE \
                 revision = revision",
            control_db
        );

        sqlx::query(&insert_sql)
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
                target: format!("{}.crm_sync_cdc_revisions", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Verifica si una revisión CDC ya fue aplicada previamente (Idempotencia persistente)
    pub async fn is_revision_applied(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
        tabla: &str,
        fila_id: u64,
        revision: &str,
    ) -> Result<bool> {
        let _timing = crate::metrics::collector::StageTimer::start("records_dependencies", 1);
        let query_sql = format!(
            "SELECT COUNT(*) AS cnt FROM `{}`.`crm_sync_cdc_revisions` \
             WHERE origen = ? AND epoch = ? AND tabla = ? AND fila_id = ? AND revision = ?",
            control_db
        );

        let row = sqlx::query(&query_sql)
            .bind(origen)
            .bind(epoch)
            .bind(tabla)
            .bind(fila_id)
            .bind(revision)
            .fetch_one(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cdc_revisions", control_db),
                source: e,
            })?;

        let cnt: i64 = row.try_get("cnt").unwrap_or(0);
        Ok(cnt > 0)
    }

    /// Actualiza el estado persistente de resolución del ACK
    #[allow(clippy::too_many_arguments)]
    pub async fn mark_revision_ack_resolution(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
        tabla: &str,
        fila_id: u64,
        revision: &str,
        resolution: AckResolution,
    ) -> Result<()> {
        let confirmed_val: i8 = if resolution.is_confirmed_to_source() {
            1
        } else {
            0
        };
        let update_sql = format!(
            "UPDATE `{}`.`crm_sync_cdc_revisions` \
             SET confirmed_to_source = ?, \
                 ack_status = ?, \
                 confirmed_at_utc = CASE WHEN ? = 1 THEN UTC_TIMESTAMP(6) ELSE confirmed_at_utc END \
             WHERE origen = ? AND epoch = ? AND tabla = ? AND fila_id = ? AND revision = ?",
            control_db
        );

        sqlx::query(&update_sql)
            .bind(confirmed_val)
            .bind(resolution.as_str())
            .bind(confirmed_val)
            .bind(origen)
            .bind(epoch)
            .bind(tabla)
            .bind(fila_id)
            .bind(revision)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cdc_revisions", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Marca una revisión como confirmada en origen tras el ACK exitoso
    pub async fn mark_revision_confirmed(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
        tabla: &str,
        fila_id: u64,
        revision: &str,
    ) -> Result<()> {
        Self::mark_revision_ack_resolution(
            pool,
            control_db,
            origen,
            epoch,
            tabla,
            fila_id,
            revision,
            AckResolution::Confirmed,
        )
        .await
    }

    /// Obtiene las revisiones aplicadas en destino pero aún no confirmadas en origen
    pub async fn get_unconfirmed_revisions(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
    ) -> Result<Vec<CdcRecord>> {
        let _timing = crate::metrics::collector::StageTimer::start("control", 1);
        let query_sql = format!(
            "SELECT tabla, fila_id, revision, source_ts_utc \
             FROM `{}`.`crm_sync_cdc_revisions` \
             WHERE confirmed_to_source = 0 AND origen = ? AND epoch = ? \
             ORDER BY id ASC LIMIT 500",
            control_db
        );

        let rows = sqlx::query(&query_sql)
            .bind(origen)
            .bind(epoch)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cdc_revisions", control_db),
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
    pub async fn get_local_epoch(pool: &MySqlPool, control_db: &str) -> Result<Option<String>> {
        let _timing = crate::metrics::collector::StageTimer::start("control", 1);
        let query_sql = format!(
            "SELECT epoch FROM `{}`.`crm_sync_state_local` WHERE id = 1",
            control_db
        );
        let row = sqlx::query(&query_sql).fetch_optional(pool).await;

        match row {
            Ok(Some(r)) => {
                let epoch = crate::database::DatabaseService::decode_str_or_bytes(&r, "epoch");
                if epoch.trim().is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(epoch))
                }
            }
            Ok(None) => Ok(None),
            Err(e) => {
                tracing::debug!(error = ?e, "No se pudo leer crm_sync_state_local (posiblemente inicialización)");
                Ok(None)
            }
        }
    }

    /// Actualiza la época validada localmente en el VPS
    pub async fn set_local_epoch(
        pool: &MySqlPool,
        control_db: &str,
        epoch: &str,
        baseline_run_id: Option<&str>,
        notes: Option<&str>,
    ) -> Result<()> {
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_state_local` \
             (id, epoch, baseline_run_id, validated_at_utc, notes) \
             VALUES (1, ?, ?, UTC_TIMESTAMP(6), ?) \
             ON DUPLICATE KEY UPDATE \
                 epoch = VALUES(epoch), \
                 baseline_run_id = VALUES(baseline_run_id), \
                 validated_at_utc = VALUES(validated_at_utc), \
                 notes = VALUES(notes)",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(epoch)
            .bind(baseline_run_id)
            .bind(notes)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_state_local", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Actualiza la época validada localmente en el VPS dentro de una transacción existente
    pub async fn set_local_epoch_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        control_db: &str,
        epoch: &str,
        baseline_run_id: Option<&str>,
        notes: Option<&str>,
    ) -> Result<()> {
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_state_local` \
             (id, epoch, baseline_run_id, validated_at_utc, notes) \
             VALUES (1, ?, ?, UTC_TIMESTAMP(6), ?) \
             ON DUPLICATE KEY UPDATE \
                 epoch = VALUES(epoch), \
                 baseline_run_id = VALUES(baseline_run_id), \
                 validated_at_utc = VALUES(validated_at_utc), \
                 notes = VALUES(notes)",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(epoch)
            .bind(baseline_run_id)
            .bind(notes)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_state_local", control_db),
                source: e,
            })?;

        Ok(())
    }

    // =========================================================================
    // MÉTODOS CDC-16 V3 (Soporte de 16 tablas, clave `uint` y `text`, recibo completo)
    // =========================================================================

    pub async fn applied_revisions_v3(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
        records: &[CdcV3Record],
    ) -> Result<std::collections::HashSet<(String, String, Vec<u8>, String)>> {
        let mut applied = std::collections::HashSet::new();
        for chunk in records.chunks(500) {
            let _timing = crate::metrics::collector::StageTimer::start("records_dependencies", 1);
            let json = serde_json::Value::Array(
                chunk
                    .iter()
                    .map(|r| {
                        serde_json::json!({
                            "tabla": r.tabla,
                            "tipo_clave": r.key.kind.as_str(),
                            "fila_id_hex": hex::encode(r.key.as_bytes()),
                            "revision": r.revision
                        })
                    })
                    .collect(),
            )
            .to_string();
            let sql = format!(
                "SELECT r.tabla, r.tipo_clave, r.fila_id_bytes, r.revision \
                 FROM `{control_db}`.crm_sync_cdc_revisions r \
                 JOIN JSON_TABLE(?, '$[*]' COLUMNS( \
                   tabla VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PATH '$.tabla', \
                   tipo_clave VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin PATH '$.tipo_clave', \
                   fila_id_hex VARCHAR(288) CHARACTER SET ascii COLLATE ascii_bin PATH '$.fila_id_hex', \
                   revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PATH '$.revision' \
                 )) j \
                 ON r.tabla = j.tabla AND r.tipo_clave = j.tipo_clave \
                    AND r.fila_id_bytes = UNHEX(j.fila_id_hex) \
                    AND BINARY r.revision = BINARY j.revision \
                 WHERE r.origen = ? AND BINARY r.epoch = BINARY ?"
            );
            for r in sqlx::query(&sql)
                .bind(json)
                .bind(origen)
                .bind(epoch)
                .fetch_all(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: "applied_revisions_v3".into(),
                    source: e,
                })?
            {
                let id_bytes: Vec<u8> =
                    r.try_get("fila_id_bytes")
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: "applied_revisions_v3.fila_id_bytes".into(),
                            source: e,
                        })?;
                applied.insert((
                    crate::database::DatabaseService::decode_str_or_bytes(&r, "tabla"),
                    crate::database::DatabaseService::decode_str_or_bytes(&r, "tipo_clave"),
                    id_bytes,
                    crate::database::DatabaseService::decode_str_or_bytes(&r, "revision"),
                ));
            }
        }
        Ok(applied)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn log_change_v3<'a>(
        tx: &mut Transaction<'a, MySql>,
        control_db: &str,
        run_id: Uuid,
        table: &str,
        key: &CdcKey,
        action: CdcAction,
        alcance_ant: Option<&Value>,
        alcance_nue: Option<&Value>,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("audit", 1);
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_cambios` \
             (run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc) \
             VALUES (?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6)) \
             ON DUPLICATE KEY UPDATE \
                 accion = VALUES(accion), \
                 alcance_nuevo = VALUES(alcance_nuevo), \
                 fecha_utc = VALUES(fecha_utc)",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(run_id.to_string())
            .bind(table)
            .bind(key.as_str())
            .bind(action.as_str())
            .bind(alcance_ant)
            .bind(alcance_nue)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cambios_v3", control_db),
                source: e,
            })?;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn log_cdc_revision_v3<'a>(
        tx: &mut Transaction<'a, MySql>,
        control_db: &str,
        origen: &str,
        epoch: &str,
        manifest_sha256: &str,
        record: &CdcV3Record,
        action: CdcAction,
        run_id: Uuid,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("audit", 1);
        let payload = serde_json::json!({
            "tabla": record.tabla,
            "tipo_clave": record.key.kind.as_str(),
            "fila_id": record.key.value,
            "revision": record.revision,
        });
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_cdc_revisions` \
             (origen, epoch, tabla, tipo_clave, fila_id, fila_id_bytes, revision, manifest_sha256, payload_json, accion, applied_run_id, source_ts_utc, applied_at_utc, confirmed_to_source, ack_status) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6), 0, 'pending') \
             ON DUPLICATE KEY UPDATE revision = revision",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(origen)
            .bind(epoch)
            .bind(&record.tabla)
            .bind(record.key.kind.as_str())
            .bind(&record.key.value)
            .bind(record.key.as_bytes())
            .bind(&record.revision)
            .bind(manifest_sha256)
            .bind(payload)
            .bind(action.as_str())
            .bind(run_id.to_string())
            .bind(record.fecha_utc)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cdc_revisions_v3", control_db),
                source: e,
            })?;

        Ok(())
    }

    pub async fn mark_batch_ack_resolution_v3(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
        records: &[CdcV3Record],
        resolutions: &[AckResolution],
    ) -> Result<()> {
        if records.len() != resolutions.len() || records.len() > 500 {
            return Err(crate::error::SyncAppError::Internal(
                "Invalid local ACK v3 batch".into(),
            ));
        }
        if records.is_empty() {
            return Ok(());
        }
        let payload = serde_json::Value::Array(
            records
                .iter()
                .zip(resolutions)
                .map(|(r, s)| {
                    serde_json::json!({
                        "tabla": r.tabla,
                        "tipo_clave": r.key.kind.as_str(),
                        "fila_id_hex": hex::encode(r.key.as_bytes()),
                        "revision": r.revision,
                        "status": s.as_str(),
                        "resolved": s.is_confirmed_to_source() as u8
                    })
                })
                .collect(),
        )
        .to_string();

        let sql = format!(
            "UPDATE `{control_db}`.crm_sync_cdc_revisions r \
             JOIN JSON_TABLE(?, '$[*]' COLUMNS ( \
               tabla VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PATH '$.tabla', \
               tipo_clave VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin PATH '$.tipo_clave', \
               fila_id_hex VARCHAR(288) CHARACTER SET ascii COLLATE ascii_bin PATH '$.fila_id_hex', \
               revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PATH '$.revision', \
               status VARCHAR(32) PATH '$.status', \
               resolved INT PATH '$.resolved' \
             )) j \
             ON r.tabla = j.tabla AND r.tipo_clave = j.tipo_clave \
                AND r.fila_id_bytes = UNHEX(j.fila_id_hex) \
                AND BINARY r.revision = BINARY j.revision \
             SET r.confirmed_to_source = j.resolved, \
                 r.ack_status = j.status, \
                 r.confirmed_at_utc = IF(j.resolved = 1, UTC_TIMESTAMP(6), r.confirmed_at_utc) \
             WHERE r.origen = ? AND BINARY r.epoch = BINARY ? AND r.confirmed_to_source = 0"
        );
        let _timing = crate::metrics::collector::StageTimer::start("local_ack_resolution", 1);
        sqlx::query(&sql)
            .bind(payload)
            .bind(origen)
            .bind(epoch)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "batch ACK v3 local resolution".into(),
                source: e,
            })?;
        Ok(())
    }

    pub async fn get_unconfirmed_revisions_v3(
        pool: &MySqlPool,
        control_db: &str,
        origen: &str,
        epoch: &str,
    ) -> Result<Vec<CdcV3Record>> {
        let _timing = crate::metrics::collector::StageTimer::start("control", 1);
        let query_sql = format!(
            "SELECT tabla, tipo_clave, fila_id_bytes, revision, source_ts_utc \
             FROM `{}`.`crm_sync_cdc_revisions` \
             WHERE confirmed_to_source = 0 AND origen = ? AND BINARY epoch = BINARY ? \
             ORDER BY id ASC LIMIT 500",
            control_db
        );

        let rows = sqlx::query(&query_sql)
            .bind(origen)
            .bind(epoch)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cdc_revisions", control_db),
                source: e,
            })?;

        let mut result = Vec::with_capacity(rows.len());
        for row in rows {
            let tabla = crate::database::DatabaseService::decode_str_or_bytes(&row, "tabla");
            let tipo_clave =
                crate::database::DatabaseService::decode_str_or_bytes(&row, "tipo_clave");
            let id_bytes: Vec<u8> =
                row.try_get("fila_id_bytes")
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: "unconfirmed fila_id_bytes".into(),
                        source: e,
                    })?;
            let fila_id = String::from_utf8(id_bytes).map_err(|e| {
                crate::error::SyncAppError::Internal(format!("UTF-8 inválido en recibo v3: {}", e))
            })?;
            let revision = crate::database::DatabaseService::decode_str_or_bytes(&row, "revision");
            let crm_table = CrmTable::from_name(&tabla).ok_or_else(|| {
                crate::error::SyncAppError::Internal(format!(
                    "Tabla inválida en recibo v3: {}",
                    tabla
                ))
            })?;
            let kind = CdcKeyKind::from_wire(&tipo_clave).ok_or_else(|| {
                crate::error::SyncAppError::Internal(format!(
                    "tipo_clave inválido en recibo v3: {}",
                    tipo_clave
                ))
            })?;
            let key = CdcKey {
                kind,
                value: fila_id,
            };
            key.validate_for_table(crm_table)?;
            let fecha_utc: DateTime<Utc> = row
                .try_get::<DateTime<Utc>, _>("source_ts_utc")
                .or_else(|_| {
                    row.try_get::<NaiveDateTime, _>("source_ts_utc")
                        .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
                })
                .unwrap_or_else(|_| Utc::now());

            result.push(CdcV3Record {
                tabla,
                key,
                revision,
                fecha_utc,
            });
        }

        Ok(result)
    }

    pub async fn get_local_state_v3(
        pool: &MySqlPool,
        control_db: &str,
    ) -> Result<Option<(String, String)>> {
        let _timing = crate::metrics::collector::StageTimer::start("control", 1);
        let query_sql = format!(
            "SELECT epoch, manifest_sha256 FROM `{}`.`crm_sync_state_local` WHERE id = 1",
            control_db
        );
        match sqlx::query(&query_sql).fetch_optional(pool).await {
            Ok(Some(r)) => {
                let epoch = crate::database::DatabaseService::decode_str_or_bytes(&r, "epoch");
                let manifest_sha256 =
                    crate::database::DatabaseService::decode_str_or_bytes(&r, "manifest_sha256");
                if epoch.trim().is_empty() {
                    Ok(None)
                } else {
                    Ok(Some((epoch, manifest_sha256)))
                }
            }
            Ok(None) => Ok(None),
            Err(e) => {
                tracing::debug!(error = ?e, "No se pudo leer crm_sync_state_local v3");
                Ok(None)
            }
        }
    }

    pub async fn set_local_baseline_tx_v3(
        tx: &mut Transaction<'_, MySql>,
        control_db: &str,
        epoch: &str,
        manifest_sha256: &str,
        baseline_run_id: Option<&str>,
        baseline_hashes_json: Option<&Value>,
        notes: Option<&str>,
    ) -> Result<()> {
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_state_local` \
             (id, epoch, manifest_sha256, baseline_run_id, baseline_hashes_json, validated_at_utc, notes) \
             VALUES (1, ?, ?, ?, ?, UTC_TIMESTAMP(6), ?) \
             ON DUPLICATE KEY UPDATE \
                 epoch = VALUES(epoch), \
                 manifest_sha256 = VALUES(manifest_sha256), \
                 baseline_run_id = VALUES(baseline_run_id), \
                 baseline_hashes_json = VALUES(baseline_hashes_json), \
                 validated_at_utc = VALUES(validated_at_utc), \
                 notes = VALUES(notes)",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(epoch)
            .bind(manifest_sha256)
            .bind(baseline_run_id)
            .bind(baseline_hashes_json)
            .bind(notes)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_state_local", control_db),
                source: e,
            })?;

        Ok(())
    }
}
