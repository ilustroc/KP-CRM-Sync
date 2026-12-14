use crate::cdc::ack_batch_v3::{
    build_ack_v3_payload, validate_v3_response, AckBatchV3Item, AckV3Outcome,
};
use crate::cdc::contract::{
    AckDiagnosis, AckStatus, CdcRecord, CdcSnapshotBatch, CdcSourceReader, CdcState, CdcV3Record,
    CdcV3SnapshotBatch, CdcV3State, SnapshotGraphMetrics,
};
use crate::database::DatabaseService;
use crate::domain::key::{is_valid_uuid_v4_lower, CdcKey, CdcKeyKind};
use crate::domain::manifest::ManifestV3;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;
use crate::error::{CdcError, DatabaseError, Result, SyncAppError};
use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{MySqlPool, Row};
use std::collections::{HashMap, HashSet};

const MAX_SNAPSHOT_READ_ATTEMPTS: u32 = 3;
const MAX_DEPENDENCY_GRAPH_HOPS: usize = 256;

/// Estado explícito del cierre de grafo de dependencias bajo un único snapshot consistente.
/// Separa estrictamente claves programadas, claves efectivamente consultadas, filas existentes
/// y ausencias confirmadas para impedir falsos candidatos a eliminación.
#[derive(Debug, Default)]
pub struct SnapshotGraphState {
    pub scheduled_keys: HashSet<(String, CdcKey)>,
    pub queried_keys: HashSet<(String, CdcKey)>,
    pub source_rows: HashMap<(String, CdcKey), DatabaseRow>,
    pub confirmed_absent_keys: HashSet<(String, CdcKey)>,
    pub probed_delete_parents: HashSet<(String, CdcKey)>,
    pub inspected_children: HashSet<(String, CdcKey)>,
    pub dependent_candidates: HashSet<(CrmTable, CdcKey)>,
}

impl SnapshotGraphState {
    /// Programa una clave para ser consultada si aún no ha sido programada ni consultada.
    /// No la marca como consultada ni como ausente.
    pub fn schedule_key(
        &mut self,
        table: CrmTable,
        key: CdcKey,
        mark_dependent: bool,
        pending: &mut HashMap<CrmTable, Vec<CdcKey>>,
    ) -> bool {
        let tuple = (table.table_name().to_string(), key.clone());
        if !self.scheduled_keys.insert(tuple) {
            return false;
        }
        if mark_dependent {
            self.dependent_candidates.insert((table, key.clone()));
        }
        pending.entry(table).or_default().push(key);
        true
    }

    /// Registra el resultado de una consulta completada en el snapshot consistente.
    /// Solo las claves ausentes tras la consulta pasan a `confirmed_absent_keys`.
    pub fn record_query_results(
        &mut self,
        table: CrmTable,
        queried_batch: &[CdcKey],
        mut fetched: HashMap<CdcKey, DatabaseRow>,
    ) {
        let tname = table.table_name().to_string();
        for k in queried_batch {
            let tuple = (tname.clone(), k.clone());
            self.scheduled_keys.insert(tuple.clone());
            self.queried_keys.insert(tuple.clone());
            if let Some(row) = fetched.remove(k) {
                self.confirmed_absent_keys.remove(&tuple);
                self.source_rows.insert(tuple, row);
            } else if !self.source_rows.contains_key(&tuple) {
                self.confirmed_absent_keys.insert(tuple);
            }
        }
        for (k, row) in fetched {
            let tuple = (tname.clone(), k);
            self.scheduled_keys.insert(tuple.clone());
            self.queried_keys.insert(tuple.clone());
            self.confirmed_absent_keys.remove(&tuple);
            self.source_rows.insert(tuple, row);
        }
    }

    /// Programa padres salientes aún no programados referenciados por filas activas existentes.
    pub fn schedule_missing_outgoing_parents(
        &mut self,
        manifest: &ManifestV3,
    ) -> HashMap<CrmTable, Vec<CdcKey>> {
        let mut to_expand: HashMap<CrmTable, Vec<CdcKey>> = HashMap::new();
        let active_rows: Vec<(String, DatabaseRow)> = self
            .source_rows
            .iter()
            .map(|((t, _), r)| (t.clone(), r.clone()))
            .collect();

        for (tname, row) in active_rows {
            let Some(table) = CrmTable::from_name(&tname) else {
                continue;
            };
            for rel in manifest.outgoing(table) {
                let Some(fk_id) = row.get(&rel.column).and_then(|v| v.as_u64()) else {
                    continue;
                };
                let Some(parent_table) = CrmTable::from_name(&rel.parent) else {
                    continue;
                };
                let parent_key = CdcKey::uint(fk_id);
                self.schedule_key(parent_table, parent_key, true, &mut to_expand);
            }
        }
        to_expand
    }

    /// Devuelve únicamente padres cuya ausencia fue confirmada en `snapshot_tx`
    /// y cuyos hijos aún no han sido inspeccionados en destino.
    pub fn take_unprobed_confirmed_absences(&mut self) -> Vec<(CrmTable, CdcKey)> {
        let mut parents: Vec<(CrmTable, CdcKey)> = self
            .confirmed_absent_keys
            .iter()
            .filter_map(|(tname, key)| {
                if self.source_rows.contains_key(&(tname.clone(), key.clone())) {
                    return None;
                }
                if self
                    .probed_delete_parents
                    .contains(&(tname.clone(), key.clone()))
                {
                    return None;
                }
                CrmTable::from_name(tname).map(|t| (t, key.clone()))
            })
            .collect();

        parents.sort_by(|(ta, ka), (tb, kb)| {
            ta.dependency_order()
                .cmp(&tb.dependency_order())
                .then_with(|| ka.cmp(kb))
        });

        for (parent_table, parent_key) in &parents {
            self.probed_delete_parents
                .insert((parent_table.table_name().to_string(), parent_key.clone()));
        }
        parents
    }
}

pub fn is_transient_snapshot_error(err: &SyncAppError) -> bool {
    let has_transient_msg = |msg: &str| {
        let lower = msg.to_ascii_lowercase();
        let permanent = lower.contains("manifest_sha256")
            || lower.contains("uuid")
            || lower.contains("no autorizada")
            || lower.contains("no convergió")
            || lower.contains("fecha_utc inválida");
        if permanent {
            return false;
        }
        lower.contains("peer closed connection")
            || lower.contains("close_notify")
            || lower.contains("connection reset")
            || lower.contains("broken pipe")
            || lower.contains("unexpected eof")
            || lower.contains("unexpected end of file")
            || lower.contains("connection closed")
            || lower.contains("lost connection")
            || lower.contains("server has gone away")
            || lower.contains("error communicating with database")
            || lower.contains("pool timed out")
            || lower.contains("timed out")
            || lower.contains("error reading from server")
    };

    let is_transient_sqlx = |e: &sqlx::Error| -> bool {
        match e {
            sqlx::Error::Io(_)
            | sqlx::Error::Tls(_)
            | sqlx::Error::PoolTimedOut
            | sqlx::Error::WorkerCrashed => true,
            sqlx::Error::Database(d) => {
                let code_transient = d
                    .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                    .is_some_and(|m| matches!(m.number(), 1020 | 1205 | 1213 | 1927 | 2006 | 2013));
                code_transient || has_transient_msg(&e.to_string())
            }
            sqlx::Error::Protocol(msg) => has_transient_msg(msg),
            other => has_transient_msg(&other.to_string()),
        }
    };

    match err {
        SyncAppError::Database(DatabaseError::ConnectionFailed { source, .. })
        | SyncAppError::Database(DatabaseError::QueryFailed { source, .. })
        | SyncAppError::Database(DatabaseError::TransactionError { source, .. }) => {
            is_transient_sqlx(source)
        }
        SyncAppError::Database(DatabaseError::Timeout { .. }) => true,
        SyncAppError::Cdc(CdcError::ReadFailed(msg)) => has_transient_msg(msg),
        _ => false,
    }
}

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

/// Consumidor CDC-16 v3 (`crm_sync_dirty_v3`, `crm_sync_state_v3`, `crm_sync_ack_batch_v3`).
/// Soporta las 16 tablas, 194 columnas exactas, identidades `uint` y `text`, cierre de grafo DAG
/// y validación estricta de `manifest_sha256`.
pub struct MariaDbCdcV3Reader {
    pool: MySqlPool,
    dirty_table_name: String,
    state_table_name: String,
}

impl MariaDbCdcV3Reader {
    pub fn new(pool: MySqlPool) -> Self {
        Self {
            pool,
            dirty_table_name: "crm_sync_dirty_v3".to_string(),
            state_table_name: "crm_sync_state_v3".to_string(),
        }
    }

    pub async fn count_pending_v3(&self) -> Result<i64> {
        let query_str = format!("SELECT COUNT(*) AS cnt FROM `{}`", self.dirty_table_name);
        let row = sqlx::query(&query_str)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| CdcError::ReadFailed(e.to_string()))?;
        Ok(row.try_get("cnt").unwrap_or(0))
    }

    pub async fn get_state_v3(&self) -> Result<CdcV3State> {
        let query_str = format!(
            "SELECT epoch, capture_active, manifest_sha256 FROM `{}` WHERE id = 1",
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
                let manifest_sha256 = DatabaseService::decode_str_or_bytes(&r, "manifest_sha256");
                let expected_sha = &ManifestV3::get().sha256;
                if &manifest_sha256 != expected_sha {
                    return Err(CdcError::ReadFailed(format!(
                        "Deriva de manifest_sha256 en origen: esperado {}, obtenido {}",
                        expected_sha, manifest_sha256
                    ))
                    .into());
                }
                Ok(CdcV3State {
                    epoch,
                    capture_active: capture_active == 1,
                    manifest_sha256,
                })
            }
            None => Err(CdcError::StateMissing.into()),
        }
    }

    pub async fn fetch_snapshot_batch_v3(
        &self,
        limit: usize,
        target_pool: &MySqlPool,
        target_schema: &str,
    ) -> Result<CdcV3SnapshotBatch> {
        self.fetch_snapshot_batch_v3_with_retries(
            limit,
            target_pool,
            target_schema,
            MAX_SNAPSHOT_READ_ATTEMPTS,
        )
        .await
    }

    pub async fn fetch_snapshot_batch_v3_with_retries(
        &self,
        limit: usize,
        target_pool: &MySqlPool,
        target_schema: &str,
        max_attempts: u32,
    ) -> Result<CdcV3SnapshotBatch> {
        let max_attempts = max_attempts.max(1);
        let mut attempt: u32 = 0;
        loop {
            attempt += 1;
            let retries = attempt - 1;
            match self
                .fetch_snapshot_batch_v3_once(limit, target_pool, target_schema, retries)
                .await
            {
                Ok(batch) => {
                    let gm = &batch.graph_metrics;
                    crate::metrics::collector::record_counter(
                        "snapshot_scheduled_keys",
                        gm.scheduled_keys,
                        0,
                    );
                    crate::metrics::collector::record_counter(
                        "snapshot_queried_keys",
                        gm.queried_keys,
                        0,
                    );
                    crate::metrics::collector::record_counter(
                        "snapshot_confirmed_absences",
                        gm.confirmed_absences,
                        0,
                    );
                    crate::metrics::collector::record_counter(
                        "snapshot_expanded_dependencies",
                        gm.expanded_dependencies,
                        gm.queries,
                    );
                    tracing::info!(
                        scheduled_keys = gm.scheduled_keys,
                        queried_keys = gm.queried_keys,
                        confirmed_absences = gm.confirmed_absences,
                        expanded_dependencies = gm.expanded_dependencies,
                        queries = gm.queries,
                        retries = gm.retries,
                        hops = gm.hops,
                        records = batch.records.len(),
                        "Snapshot CDC-16 v3 completado"
                    );
                    return Ok(batch);
                }
                Err(err) => {
                    let transient = is_transient_snapshot_error(&err);
                    if !transient || attempt >= max_attempts {
                        return Err(err);
                    }
                    crate::metrics::collector::record_counter("snapshot_retries", 1, 0);
                    tracing::warn!(
                        attempt,
                        max_attempts,
                        error = %err,
                        "Desconexión transitoria leyendo snapshot CDC-16 v3; descartando snapshot fallido y reintentando con nueva transacción consistente"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(100 * u64::from(attempt)))
                        .await;
                }
            }
        }
    }

    async fn fetch_snapshot_batch_v3_once(
        &self,
        limit: usize,
        target_pool: &MySqlPool,
        target_schema: &str,
        retries: u32,
    ) -> Result<CdcV3SnapshotBatch> {
        let limit = limit.clamp(1, 500);
        let manifest = ManifestV3::get();
        let mut query_count: u64 = 0;

        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: "Origen MariaDB Hostinger (Snapshot v3)".into(),
                source: e,
            })?;

        let setup_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        sqlx::query("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
            .execute(&mut *conn)
            .await
            .map_err(|e| CdcError::ReadFailed(format!("Error estableciendo NAMES v3: {}", e)))?;
        sqlx::query("SET SESSION time_zone = '+00:00'")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error estableciendo time_zone v3: {}", e))
            })?;
        drop(setup_timing);

        let isolation_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error configurando aislamiento v3: {}", e))
            })?;
        drop(isolation_timing);

        let snap_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        let mut snapshot_tx = sqlx::Connection::begin_with(
            &mut *conn,
            "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
        )
        .await
        .map_err(|e| {
            CdcError::ReadFailed(format!("Error iniciando consistent snapshot v3: {}", e))
        })?;
        query_count += 1;
        drop(snap_timing);

        let state_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        let state_sql = format!(
            "SELECT epoch, capture_active, manifest_sha256 FROM `{}` WHERE id = 1",
            self.state_table_name
        );
        let state_row = sqlx::query(&state_sql)
            .fetch_optional(&mut *snapshot_tx)
            .await
            .map_err(|e| CdcError::ReadFailed(format!("Error leyendo crm_sync_state_v3: {}", e)))?;
        query_count += 1;
        let state = match state_row {
            Some(r) => {
                let epoch = DatabaseService::decode_str_or_bytes(&r, "epoch");
                let capture_active: u8 = r.try_get("capture_active").unwrap_or(0);
                let manifest_sha256 = DatabaseService::decode_str_or_bytes(&r, "manifest_sha256");
                if manifest_sha256 != manifest.sha256 {
                    return Err(CdcError::ReadFailed(format!(
                        "Deriva de manifest_sha256 en snapshot origen: esperado {}, obtenido {}",
                        manifest.sha256, manifest_sha256
                    ))
                    .into());
                }
                CdcV3State {
                    epoch,
                    capture_active: capture_active == 1,
                    manifest_sha256,
                }
            }
            None => return Err(CdcError::StateMissing.into()),
        };
        drop(state_timing);

        let dirty_timing = crate::metrics::collector::StageTimer::start("dirty_read", 1);
        let dirty_sql = format!(
            "SELECT tabla, tipo_clave, fila_id, revision, fecha_utc \
             FROM `{}` FORCE INDEX (crm_sync_poll_v3) \
             ORDER BY fecha_utc, tabla, tipo_clave, fila_id \
             LIMIT ?",
            self.dirty_table_name
        );
        let dirty_rows = sqlx::query(&dirty_sql)
            .bind(limit as u64)
            .fetch_all(&mut *snapshot_tx)
            .await
            .map_err(|e| CdcError::ReadFailed(format!("Error leyendo crm_sync_dirty_v3: {}", e)))?;
        query_count += 1;
        drop(dirty_timing);

        let mut records = Vec::with_capacity(dirty_rows.len());
        let mut graph = SnapshotGraphState::default();
        let mut initial_keys_by_table: HashMap<CrmTable, Vec<CdcKey>> = HashMap::new();
        let mut seen_revisions: HashSet<(String, CdcKey, String)> = HashSet::new();

        for row in dirty_rows {
            let tabla = DatabaseService::decode_str_or_bytes(&row, "tabla");
            let tipo_clave = DatabaseService::decode_str_or_bytes(&row, "tipo_clave");
            let fila_id = DatabaseService::decode_str_or_bytes(&row, "fila_id");
            let revision = DatabaseService::decode_str_or_bytes(&row, "revision");
            if !is_valid_uuid_v4_lower(&revision) {
                return Err(CdcError::ReadFailed(format!(
                    "Revisión UUID inválida en dirty v3: '{}'",
                    revision
                ))
                .into());
            }
            let crm_table = CrmTable::from_name(&tabla).ok_or_else(|| {
                CdcError::ReadFailed(format!("Tabla no autorizada en dirty v3: '{}'", tabla))
            })?;
            let key = CdcKey::parse_and_validate(crm_table, &tipo_clave, &fila_id)?;
            let fecha_utc: DateTime<Utc> = row
                .try_get::<DateTime<Utc>, _>("fecha_utc")
                .or_else(|_| {
                    row.try_get::<NaiveDateTime, _>("fecha_utc")
                        .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
                })
                .map_err(|e| CdcError::ReadFailed(format!("fecha_utc inválida: {}", e)))?;

            seen_revisions.insert((tabla.clone(), key.clone(), revision.clone()));
            graph.schedule_key(crm_table, key.clone(), false, &mut initial_keys_by_table);
            records.push(CdcV3Record {
                tabla,
                key,
                revision,
                fecha_utc,
            });
        }

        for (table, mut keys) in initial_keys_by_table {
            keys.sort();
            keys.dedup();
            query_count += keys.chunks(200).len() as u64;
            let fetched =
                DatabaseService::fetch_rows_by_cdc_keys_conn(&mut snapshot_tx, None, table, &keys)
                    .await?;
            graph.record_query_results(table, &keys, fetched);
        }

        // Cierre iterativo multi-nivel del grafo de dependencias (RESTRICT, SET NULL y CASCADE).
        // Solo los registros cuya ausencia fue confirmada tras consulta en `snapshot_tx` pueden
        // expandir hijos en destino; los padres existentes o pendientes nunca se expanden como deletes.
        let mut hops: u64 = 0;
        for hop in 0..=MAX_DEPENDENCY_GRAPH_HOPS {
            let mut to_expand = graph.schedule_missing_outgoing_parents(manifest);
            let confirmed_delete_parents = graph.take_unprobed_confirmed_absences();

            for (parent_table, parent_key) in confirmed_delete_parents {
                let Some(parent_u64) = parent_key.as_u64() else {
                    continue;
                };
                for rel in manifest.incoming(parent_table) {
                    let Some(child_table) = CrmTable::from_name(&rel.child) else {
                        continue;
                    };
                    // Paginación secuencial completa por PK (sin tope de 500 ni OFFSET)
                    let mut last_cid: u64 = 0;
                    loop {
                        let sql = format!(
                            "SELECT id FROM `{}`.`{}` WHERE `{}` = ? AND id > ? ORDER BY id ASC LIMIT 1000",
                            target_schema, rel.child, rel.column
                        );
                        query_count += 1;
                        let child_rows = sqlx::query(&sql)
                            .bind(parent_u64)
                            .bind(last_cid)
                            .fetch_all(target_pool)
                            .await
                            .map_err(|e| DatabaseError::QueryFailed {
                                target: format!(
                                    "{}.{} dependency child lookup",
                                    target_schema, rel.child
                                ),
                                source: e,
                            })?;
                        if child_rows.is_empty() {
                            break;
                        }
                        for cr in child_rows {
                            let cid: u64 =
                                cr.try_get("id").map_err(|e| DatabaseError::QueryFailed {
                                    target: "dependency child id".into(),
                                    source: e,
                                })?;
                            last_cid = last_cid.max(cid);
                            let ckey = CdcKey::uint(cid);
                            graph
                                .inspected_children
                                .insert((rel.child.clone(), ckey.clone()));
                            graph.schedule_key(child_table, ckey, true, &mut to_expand);
                        }
                    }
                }
            }

            if to_expand.is_empty() {
                break;
            }
            if hop == MAX_DEPENDENCY_GRAPH_HOPS {
                return Err(CdcError::ReadFailed(format!(
                    "El grafo de dependencias CDC-16 no convergió después de {} saltos; abortando sin escrituras ni ACK",
                    MAX_DEPENDENCY_GRAPH_HOPS
                ))
                .into());
            }
            hops += 1;

            for (tbl, mut keys) in to_expand {
                keys.sort();
                keys.dedup();
                query_count += keys.chunks(200).len() as u64;
                let fetched = DatabaseService::fetch_rows_by_cdc_keys_conn(
                    &mut snapshot_tx,
                    None,
                    tbl,
                    &keys,
                )
                .await?;
                graph.record_query_results(tbl, &keys, fetched);

                // Traer también revisiones reales en crm_sync_dirty_v3 sin fabricar ACKs para filas limpias
                for chunk in keys.chunks(200) {
                    let _timing =
                        crate::metrics::collector::StageTimer::start("records_dependencies", 1);
                    query_count += 1;
                    let placeholders = vec!["?"; chunk.len()].join(",");
                    let dirty_expand_sql = format!(
                        "SELECT tabla, tipo_clave, fila_id, revision, fecha_utc \
                         FROM `{}` WHERE tabla = ? AND tipo_clave = ? AND fila_id IN ({})",
                        self.dirty_table_name, placeholders
                    );
                    let mut q = sqlx::query(&dirty_expand_sql)
                        .bind(tbl.table_name())
                        .bind(tbl.key_kind().as_str());
                    for k in chunk {
                        q = q.bind(&k.value);
                    }
                    let extra_rows = q
                        .fetch_all(&mut *snapshot_tx)
                        .await
                        .map_err(|e| CdcError::ReadFailed(e.to_string()))?;
                    for row in extra_rows {
                        let fila_id = DatabaseService::decode_str_or_bytes(&row, "fila_id");
                        let revision = DatabaseService::decode_str_or_bytes(&row, "revision");
                        let key =
                            CdcKey::parse_and_validate(tbl, tbl.key_kind().as_str(), &fila_id)?;
                        if seen_revisions.insert((
                            tbl.table_name().to_string(),
                            key.clone(),
                            revision.clone(),
                        )) {
                            let fecha_utc: DateTime<Utc> = row
                                .try_get::<DateTime<Utc>, _>("fecha_utc")
                                .or_else(|_| {
                                    row.try_get::<NaiveDateTime, _>("fecha_utc").map(|ndt| {
                                        DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc)
                                    })
                                })
                                .map_err(|e| {
                                    CdcError::ReadFailed(format!("fecha_utc inválida: {}", e))
                                })?;
                            records.push(CdcV3Record {
                                tabla: tbl.table_name().to_string(),
                                key,
                                revision,
                                fecha_utc,
                            });
                        }
                    }
                }
            }
        }

        // Confirmar en el mismo snapshot si el origen tiene 0 referencias entrantes hacia ausencias confirmadas
        let mut empty_fk_refs: HashSet<(String, CdcKey, String)> = HashSet::new();
        let mut confirmed_absent_sorted: Vec<(String, CdcKey)> =
            graph.confirmed_absent_keys.iter().cloned().collect();
        confirmed_absent_sorted.sort();
        for (tname, key) in &confirmed_absent_sorted {
            let Some(parent_table) = CrmTable::from_name(tname) else {
                continue;
            };
            let Some(parent_u64) = key.as_u64() else {
                continue;
            };
            for rel in manifest.incoming(parent_table) {
                let probe_sql = format!(
                    "SELECT 1 FROM `{}` WHERE `{}` = ? LIMIT 1",
                    rel.child, rel.column
                );
                query_count += 1;
                let exists = sqlx::query(&probe_sql)
                    .bind(parent_u64)
                    .fetch_optional(&mut *snapshot_tx)
                    .await
                    .map_err(|e| {
                        CdcError::ReadFailed(format!(
                            "Error verificando referencias entrantes {}.{}: {}",
                            rel.child, rel.column, e
                        ))
                    })?;
                if exists.is_none() {
                    empty_fk_refs.insert((rel.child.clone(), key.clone(), rel.column.clone()));
                }
            }
        }

        let record_key_set: HashSet<(String, CdcKey)> = records
            .iter()
            .map(|r| (r.tabla.clone(), r.key.clone()))
            .collect();
        let mut dependent_child_keys: Vec<(CrmTable, CdcKey)> = graph
            .dependent_candidates
            .into_iter()
            .filter(|(t, k)| !record_key_set.contains(&(t.table_name().to_string(), k.clone())))
            .collect();
        dependent_child_keys.sort_by(|(ta, ka), (tb, kb)| {
            ta.dependency_order()
                .cmp(&tb.dependency_order())
                .then_with(|| ka.cmp(kb))
        });

        let _commit_timing = crate::metrics::collector::StageTimer::start("source_snapshot", 1);
        snapshot_tx.commit().await.map_err(|e| {
            CdcError::ReadFailed(format!("Error cerrando snapshot v3 COMMIT: {}", e))
        })?;
        query_count += 1;

        let graph_metrics = SnapshotGraphMetrics {
            scheduled_keys: graph.scheduled_keys.len() as u64,
            queried_keys: graph.queried_keys.len() as u64,
            confirmed_absences: graph.confirmed_absent_keys.len() as u64,
            expanded_dependencies: dependent_child_keys.len() as u64,
            queries: query_count,
            retries: u64::from(retries),
            hops,
        };

        Ok(CdcV3SnapshotBatch {
            state,
            records,
            source_rows: graph.source_rows,
            empty_fk_refs,
            inspected_children: graph.inspected_children,
            dependent_child_keys,
            graph_metrics,
        })
    }

    pub async fn acknowledge_batch_v3(
        &self,
        epoch: &str,
        records: &[CdcV3Record],
    ) -> Result<Vec<AckV3Outcome>> {
        if !is_valid_uuid_v4_lower(epoch) {
            return Err(CdcError::AckFailed("Epoch UUID inválido para ACK v3".into()).into());
        }
        let payload = build_ack_v3_payload(records)?;
        let mut attempt = 0;

        let rows = loop {
            attempt += 1;
            let timing = crate::metrics::collector::StageTimer::start("remote_ack", 1);
            let result = sqlx::query("CALL crm_sync_ack_batch_v3(?, ?)")
                .bind(epoch)
                .bind(&payload)
                .fetch_all(&self.pool)
                .await;
            drop(timing);
            match result {
                Ok(rows) => break rows,
                Err(e) => {
                    let transient = e
                        .as_database_error()
                        .and_then(|d| d.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .is_some_and(|d| matches!(d.number(), 1020 | 1205 | 1213));
                    if !transient || attempt >= 3 {
                        return Err(
                            CdcError::AckFailed(format!("crm_sync_ack_batch_v3: {e}")).into()
                        );
                    }
                    tracing::warn!(attempt, error = %e, "Reintentando ACK batch v3 tras error transitorio");
                    tokio::time::sleep(std::time::Duration::from_millis(25 * attempt)).await;
                }
            }
        };

        let mut items = Vec::with_capacity(rows.len());
        let expected_cols = [
            "contract_version",
            "idx",
            "epoch",
            "tabla",
            "tipo_clave",
            "fila_id",
            "revision",
            "status",
            "current_revision",
            "current_fila_id",
        ];

        for row in rows {
            let decode = |e: sqlx::Error| CdcError::AckFailed(format!("ACK v3 decode: {e}"));
            if !row
                .columns()
                .iter()
                .map(sqlx::Column::name)
                .eq(expected_cols)
            {
                return Err(CdcError::AckFailed("Unexpected ACK v3 result schema".into()).into());
            }
            items.push(AckBatchV3Item {
                contract_version: row.try_get::<i32, _>(0).map_err(decode)? as u32,
                idx: row.try_get::<i32, _>(1).map_err(decode)? as usize,
                epoch: decode_ordinal_req_str(&row, 2).map_err(decode)?,
                tabla: decode_ordinal_req_str(&row, 3).map_err(decode)?,
                tipo_clave: decode_ordinal_req_str(&row, 4).map_err(decode)?,
                fila_id: decode_ordinal_req_str(&row, 5).map_err(decode)?,
                revision: decode_ordinal_req_str(&row, 6).map_err(decode)?,
                status: decode_ordinal_req_str(&row, 7).map_err(decode)?,
                current_revision: decode_ordinal_opt_str(&row, 8).map_err(decode)?,
                current_fila_id: decode_ordinal_opt_str(&row, 9).map_err(decode)?,
            });
        }

        validate_v3_response(epoch, records, &items)
    }
}

fn decode_ordinal_opt_str(
    row: &sqlx::mysql::MySqlRow,
    idx: usize,
) -> std::result::Result<Option<String>, sqlx::Error> {
    match row.try_get::<Option<String>, _>(idx) {
        Ok(v) => Ok(v),
        Err(_) => match row.try_get::<Option<Vec<u8>>, _>(idx)? {
            Some(b) => Ok(Some(
                String::from_utf8(b).map_err(|e| sqlx::Error::Decode(Box::new(e)))?,
            )),
            None => Ok(None),
        },
    }
}

fn decode_ordinal_req_str(
    row: &sqlx::mysql::MySqlRow,
    idx: usize,
) -> std::result::Result<String, sqlx::Error> {
    decode_ordinal_opt_str(row, idx)?
        .ok_or_else(|| sqlx::Error::Decode("Valor NULL inesperado en ACK v3".into()))
}
