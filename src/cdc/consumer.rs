use crate::cdc::contract::{
    AckDiagnosis, AckStatus, CdcRecord, CdcSnapshotBatch, CdcSourceReader, CdcState,
};
use crate::database::DatabaseService;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;
use crate::error::{CdcError, DatabaseError, Result};
use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{MySqlPool, Row};
use std::collections::HashMap;

pub struct MariaDbDirtyTableReader {
    pool: MySqlPool,
    dirty_table_name: String,
    state_table_name: String,
}

impl MariaDbDirtyTableReader {
    /// One remote round trip; v1 remains available for older consumers.
    /// Missing v2 is a deployment error, never a silent per-row fallback.
    pub async fn acknowledge_batch(
        &self,
        epoch: &str,
        records: &[CdcRecord],
    ) -> Result<Vec<crate::audit::logger::AckResolution>> {
        use crate::cdc::ack_batch::{validate_response, AckBatchItem, ACK_BATCH_LIMIT};
        if records.is_empty() || records.len() > ACK_BATCH_LIMIT {
            return Err(CdcError::AckFailed("ACK v2 requires 1..500 records".into()).into());
        }
        let payload = serde_json::Value::Array(
            records
                .iter()
                .map(|r| {
                    serde_json::json!({
                        "tabla":r.tabla, "fila_id":r.fila_id.to_string(), "revision":r.revision
                    })
                })
                .collect(),
        )
        .to_string();
        let mut attempt = 0;
        let rows = loop {
            attempt += 1;
            let timing = crate::metrics::collector::StageTimer::start("remote_ack", 1);
            let result = sqlx::query("CALL crm_sync_ack_batch_v2(?, ?)")
                .bind(epoch)
                .bind(&payload)
                .fetch_all(&self.pool)
                .await;
            drop(timing);
            match result {
                Ok(rows) => break rows,
                Err(e) => {
                    // The procedure rolls back the entire batch on SQL errors.
                    // MariaDB can report 1020 when a locking read waits for a
                    // concurrent REPLACE of dirty. Bound retries to three calls.
                    let transient = e
                        .as_database_error()
                        .and_then(|d| d.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .is_some_and(|d| matches!(d.number(), 1020 | 1205 | 1213));
                    if !transient || attempt >= 3 {
                        return Err(
                            CdcError::AckFailed(format!("crm_sync_ack_batch_v2: {e}")).into()
                        );
                    }
                    tracing::warn!(attempt,error=%e,"Retrying rolled-back ACK batch");
                    tokio::time::sleep(std::time::Duration::from_millis(25 * attempt)).await;
                }
            }
        };
        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let decode = |e: sqlx::Error| CdcError::AckFailed(format!("ACK v2 decode: {e}"));
            // SQLx 0.8/MariaDB prepared CALL has no name map at PREPARE time.
            // Validate actual EXECUTE column metadata, then decode by ordinal.
            let expected = [
                "contract_version",
                "idx",
                "epoch",
                "tabla",
                "fila_id",
                "revision",
                "status",
                "current_revision",
            ];
            if !row.columns().iter().map(sqlx::Column::name).eq(expected) {
                return Err(CdcError::AckFailed("Unexpected ACK v2 result schema".into()).into());
            }
            items.push(AckBatchItem {
                contract_version: row.try_get::<i32, _>(0).map_err(decode)? as u32,
                idx: row.try_get::<i32, _>(1).map_err(decode)? as usize,
                epoch: row.try_get(2).map_err(decode)?,
                tabla: row.try_get(3).map_err(decode)?,
                fila_id: row.try_get(4).map_err(decode)?,
                revision: row.try_get(5).map_err(decode)?,
                status: row.try_get(6).map_err(decode)?,
                current_revision: row.try_get(7).map_err(decode)?,
            });
        }
        validate_response(epoch, records, &items)
    }

    pub fn new(pool: MySqlPool) -> Self {
        Self {
            pool,
            dirty_table_name: "crm_sync_dirty".to_string(),
            state_table_name: "crm_sync_state".to_string(),
        }
    }

    pub fn with_table_name(pool: MySqlPool, table_name: String) -> Self {
        Self {
            pool,
            dirty_table_name: table_name,
            state_table_name: "crm_sync_state".to_string(),
        }
    }

    /// Obtiene el total de registros pendientes en la cola CDC
    pub async fn count_pending(&self) -> Result<i64> {
        let query_str = format!("SELECT COUNT(*) AS cnt FROM `{}`", self.dirty_table_name);
        let row = sqlx::query(&query_str)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| CdcError::ReadFailed(e.to_string()))?;

        let cnt: i64 = row.try_get("cnt").unwrap_or(0);
        Ok(cnt)
    }

    /// Obtiene el estado actual del CDC en MariaDB Hostinger
    pub async fn get_state(&self) -> Result<CdcState> {
        let query_str = format!(
            "SELECT epoch, capture_active FROM `{}` WHERE id = 1",
            self.state_table_name
        );
        let row = sqlx::query(&query_str)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| CdcError::ReadFailed(e.to_string()))?;

        match row {
            Some(r) => {
                let epoch = DatabaseService::decode_str_or_bytes(&r, "epoch");
                let capture_active: u8 = r.try_get("capture_active").unwrap_or(0);
                Ok(CdcState {
                    epoch,
                    capture_active: capture_active == 1,
                })
            }
            None => Err(CdcError::StateMissing.into()),
        }
    }
}

#[async_trait::async_trait]
impl CdcSourceReader for MariaDbDirtyTableReader {
    async fn fetch_snapshot_batch(&self, limit: usize) -> Result<CdcSnapshotBatch> {
        // Regla obligatoria: Toda la lectura del lote se ejecuta en una única conexión
        // y bajo la misma vista transaccional con REPEATABLE READ y snapshot consistente.
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: "Origen MariaDB Hostinger (Snapshot)".into(),
                source: e,
            })?;

        let setup_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        // 1. Configurar snapshot consistente de solo lectura
        sqlx::query("SET SESSION time_zone = '+00:00'")
            .execute(&mut *conn)
            .await
            .map_err(|e| CdcError::ReadFailed(format!("Error estableciendo time_zone: {}", e)))?;

        drop(setup_timing);
        let isolation_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error configurando nivel de aislamiento: {}", e))
            })?;

        drop(isolation_timing);
        let setup_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        // SQLx owns rollback on every early error; never return an open raw
        // snapshot transaction to the connection pool.
        let mut snapshot_tx = sqlx::Connection::begin_with(
            &mut *conn,
            "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
        )
        .await
        .map_err(|e| CdcError::ReadFailed(format!("Error iniciando consistent snapshot: {}", e)))?;

        drop(setup_timing);
        let state_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        // 2. Leer estado de captura en la misma transacción
        let state_query = format!(
            "SELECT epoch, capture_active FROM `{}` WHERE id = 1",
            self.state_table_name
        );
        let state_row = sqlx::query(&state_query)
            .fetch_optional(&mut *snapshot_tx)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error consultando crm_sync_state: {}", e))
            })?;

        let state = match state_row {
            Some(r) => {
                let epoch = DatabaseService::decode_str_or_bytes(&r, "epoch");
                let capture_active: u8 = r.try_get("capture_active").unwrap_or(0);
                CdcState {
                    epoch,
                    capture_active: capture_active == 1,
                }
            }
            None => {
                return Err(CdcError::StateMissing.into());
            }
        };

        drop(state_timing);
        let dirty_timing = crate::metrics::collector::StageTimer::start("dirty_read", 1);
        // 3. Consultar claves pendientes utilizando FORCE INDEX (crm_sync_poll)
        let dirty_query = format!(
            "SELECT tabla, fila_id, revision, fecha_utc \
             FROM `{}` FORCE INDEX (crm_sync_poll) \
             ORDER BY fecha_utc, tabla, fila_id \
             LIMIT {}",
            self.dirty_table_name, limit
        );

        let dirty_rows = sqlx::query(&dirty_query)
            .fetch_all(&mut *snapshot_tx)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error consultando crm_sync_dirty: {}", e))
            })?;

        drop(dirty_timing);
        let mut records = Vec::with_capacity(dirty_rows.len());
        let mut ids_by_table: HashMap<String, Vec<u64>> = HashMap::new();

        for row in dirty_rows {
            let tabla = DatabaseService::decode_str_or_bytes(&row, "tabla");
            let fila_id: u64 = row
                .try_get::<u64, _>("fila_id")
                .or_else(|_| row.try_get::<i64, _>("fila_id").map(|v| v as u64))
                .unwrap_or(0);

            let revision = DatabaseService::decode_str_or_bytes(&row, "revision");
            let fecha_utc: DateTime<Utc> = row
                .try_get::<DateTime<Utc>, _>("fecha_utc")
                .or_else(|_| {
                    row.try_get::<NaiveDateTime, _>("fecha_utc")
                        .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
                })
                .unwrap_or_else(|_| Utc::now());

            records.push(CdcRecord {
                tabla: tabla.clone(),
                fila_id,
                revision,
                fecha_utc,
            });

            ids_by_table.entry(tabla).or_default().push(fila_id);
        }

        // 4. Cargar proyecciones de las filas de negocio bajo el mismo snapshot consistente
        let mut source_rows = HashMap::new();

        for (table_name, mut ids) in ids_by_table {
            ids.sort_unstable();
            ids.dedup();

            let crm_table = match CrmTable::from_name(&table_name) {
                Some(t) if t.is_pilot() => t,
                _ => {
                    tracing::warn!(
                        table = table_name,
                        "Tabla no autorizada o no contemplada en el piloto CDC, omitiendo lectura"
                    );
                    continue;
                }
            };

            let pilot_columns = crm_table.pilot_columns();
            let cols_sql = pilot_columns
                .iter()
                .map(|c| format!("`{}`", c))
                .collect::<Vec<_>>()
                .join(", ");

            // Paginamos por lotes de 200 IDs para no exceder los límites de parámetros SQL
            for chunk in ids.chunks(200) {
                let _timing =
                    crate::metrics::collector::StageTimer::start("records_dependencies", 1);
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let query_sql = format!(
                    "SELECT {} FROM `{}` WHERE `{}` IN ({})",
                    cols_sql,
                    crm_table.table_name(),
                    crm_table.primary_key(),
                    placeholders
                );

                let mut query = sqlx::query(&query_sql);
                for id in chunk {
                    query = query.bind(*id);
                }

                let bus_rows = query.fetch_all(&mut *snapshot_tx).await.map_err(|e| {
                    CdcError::ReadFailed(format!(
                        "Error leyendo proyección de '{}' en snapshot: {}",
                        table_name, e
                    ))
                })?;

                for r in bus_rows {
                    let db_row = DatabaseService::row_to_database_row(&r, pilot_columns);
                    if let Some(id_val) = db_row.get("id").and_then(|v| v.as_u64()) {
                        source_rows.insert((table_name.clone(), id_val), db_row);
                    }
                }
            }
        }

        // A dirty page is a transport page, not a consistency boundary.  Expand
        // parent records needed by assignments in this page while we still hold
        // the same MariaDB snapshot.  If the parent itself is dirty, its real
        // revision is brought into this transaction and will be ACKed normally.
        // This fixes child-before-parent pages (including batch-size=1) without
        // inventing a revision or acknowledging a record we did not persist.
        let mut parent_ids: HashMap<&str, Vec<u64>> = HashMap::new();
        for ((table, _), row) in &source_rows {
            if table != "asignar_clientes" {
                continue;
            }
            if let Some(id) = row.get("cliente_cuenta_id").and_then(|v| v.as_u64()) {
                parent_ids.entry("clientes_cuentas").or_default().push(id);
            }
            for col in [
                "solicitante_user_id",
                "asesor_destino_user_id",
                "aprobado_por_user_id",
            ] {
                if let Some(id) = row.get(col).and_then(|v| v.as_u64()) {
                    parent_ids.entry("users").or_default().push(id);
                }
            }
        }

        // Parent rows are loaded even when they are clean; BatchProcessor only
        // uses them to satisfy a missing parent whose dirty revision was also
        // expanded below.  A clean missing parent therefore fails validation
        // instead of silently repairing a broken baseline.
        for (table_name, ids) in &parent_ids {
            let Some(table) = CrmTable::from_name(table_name) else {
                continue;
            };
            let mut ids = ids.clone();
            ids.sort_unstable();
            ids.dedup();
            for chunk in ids.chunks(200) {
                let _timing =
                    crate::metrics::collector::StageTimer::start("records_dependencies", 1);
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let cols = table
                    .pilot_columns()
                    .iter()
                    .map(|c| format!("`{}`", c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "SELECT {} FROM `{}` WHERE id IN ({})",
                    cols,
                    table.table_name(),
                    placeholders
                );
                let mut q = sqlx::query(&sql);
                for id in chunk {
                    q = q.bind(*id);
                }
                for row in q
                    .fetch_all(&mut *snapshot_tx)
                    .await
                    .map_err(|e| CdcError::ReadFailed(e.to_string()))?
                {
                    let db_row = DatabaseService::row_to_database_row(&row, table.pilot_columns());
                    if let Some(id) = db_row.get("id").and_then(|v| v.as_u64()) {
                        source_rows.insert(((*table_name).to_string(), id), db_row);
                    }
                }
            }
        }

        let mut seen: std::collections::HashSet<_> = records
            .iter()
            .map(|r| (r.tabla.clone(), r.fila_id, r.revision.clone()))
            .collect();
        for (table_name, mut ids) in parent_ids {
            ids.sort_unstable();
            ids.dedup();
            for chunk in ids.chunks(200) {
                let _timing =
                    crate::metrics::collector::StageTimer::start("records_dependencies", 1);
                let sql = format!("SELECT tabla,fila_id,revision,fecha_utc FROM `{}` WHERE tabla=? AND fila_id IN ({})",
                    self.dirty_table_name, vec!["?";chunk.len()].join(","));
                let mut query = sqlx::query(&sql).bind(table_name);
                for id in chunk {
                    query = query.bind(*id);
                }
                for row in query
                    .fetch_all(&mut *snapshot_tx)
                    .await
                    .map_err(|e| CdcError::ReadFailed(e.to_string()))?
                {
                    let revision = DatabaseService::decode_str_or_bytes(&row, "revision");
                    let fila_id: u64 = row
                        .try_get("fila_id")
                        .map_err(|e| CdcError::ReadFailed(e.to_string()))?;
                    if seen.insert((table_name.to_string(), fila_id, revision.clone())) {
                        let date: NaiveDateTime = row
                            .try_get("fecha_utc")
                            .map_err(|e| CdcError::ReadFailed(e.to_string()))?;
                        records.push(CdcRecord {
                            tabla: table_name.to_string(),
                            fila_id,
                            revision,
                            fecha_utc: DateTime::<Utc>::from_naive_utc_and_offset(date, Utc),
                        });
                    }
                }
            }
        }

        let _commit_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        // 5. Cerrar la transacción corta de origen
        snapshot_tx
            .commit()
            .await
            .map_err(|e| CdcError::ReadFailed(format!("Error cerrando snapshot COMMIT: {}", e)))?;

        Ok(CdcSnapshotBatch {
            state,
            records,
            source_rows,
        })
    }

    async fn acknowledge_revision(
        &self,
        epoch: &str,
        tabla: &str,
        fila_id: u64,
        revision: &str,
    ) -> Result<AckStatus> {
        let ack_sql = "CALL crm_sync_ack_v1(?, ?, ?, ?)";
        let row = sqlx::query(ack_sql)
            .bind(epoch)
            .bind(tabla)
            .bind(fila_id)
            .bind(revision)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                CdcError::AckFailed(format!(
                    "Error ejecutando crm_sync_ack_v1({}, {}, {}): {}",
                    tabla, fila_id, revision, e
                ))
            })?;

        let confirmed: i64 = row
            .try_get::<i64, _>("confirmed")
            .or_else(|_| row.try_get::<i32, _>("confirmed").map(|v| v as i64))
            .or_else(|_| row.try_get::<u64, _>("confirmed").map(|v| v as i64))
            .or_else(|_| row.try_get::<i64, _>(0))
            .unwrap_or(0);

        if confirmed == 1 {
            Ok(AckStatus::Confirmed)
        } else {
            Ok(AckStatus::Rejected)
        }
    }

    async fn diagnose_rejected_ack(
        &self,
        expected_epoch: &str,
        tabla: &str,
        fila_id: u64,
        expected_revision: &str,
    ) -> Result<AckDiagnosis> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: "Diagnóstico consistente de ACK en origen".into(),
                source: e,
            })?;

        sqlx::query("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!(
                    "Error iniciando snapshot para diagnóstico ACK: {}",
                    e
                ))
            })?;

        // 1. Leer estado actual de captura y época bajo el snapshot
        let state_query = format!(
            "SELECT epoch, capture_active FROM `{}` WHERE id = 1",
            self.state_table_name
        );
        let state_row = sqlx::query(&state_query)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!(
                    "Error consultando crm_sync_state en diagnóstico: {}",
                    e
                ))
            })?;

        let (current_epoch, capture_active) = match state_row {
            Some(r) => {
                let ep = DatabaseService::decode_str_or_bytes(&r, "epoch");
                let ca: u8 = r.try_get("capture_active").unwrap_or(0);
                (ep, ca == 1)
            }
            None => {
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Ok(AckDiagnosis::EpochMismatchOrInactive);
            }
        };

        if !capture_active || current_epoch != expected_epoch {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            return Ok(AckDiagnosis::EpochMismatchOrInactive);
        }

        // 2. Consultar crm_sync_dirty bajo la misma transacción
        let check_query = format!(
            "SELECT revision FROM `{}` WHERE tabla = ? AND fila_id = ?",
            self.dirty_table_name
        );
        let row_opt = sqlx::query(&check_query)
            .bind(tabla)
            .bind(fila_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!(
                    "Error verificando revisión rechazada en crm_sync_dirty: {}",
                    e
                ))
            })?;

        let _ = sqlx::query("COMMIT").execute(&mut *conn).await;

        match row_opt {
            Some(r) => {
                let current_rev = DatabaseService::decode_str_or_bytes(&r, "revision");
                if current_rev != expected_revision {
                    Ok(AckDiagnosis::Superseded {
                        current_revision: current_rev,
                    })
                } else {
                    Ok(AckDiagnosis::SameRevisionStillPending {
                        current_revision: current_rev,
                    })
                }
            }
            None => Ok(AckDiagnosis::AlreadyAbsent),
        }
    }
}
