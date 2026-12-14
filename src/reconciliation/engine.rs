use crate::audit::AuditLogger;
use crate::cdc::contract::CdcAction;
use crate::database::DatabaseService;
use crate::domain::key::CdcKey;
use crate::domain::manifest::{compute_spec_row_digest, ManifestV3, TableDigestAccumulator};
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result, SyncError};
use crate::reconciliation::comparator::{
    RowComparator, RowDifference, RowDifferenceV3, TableReconciliationStats,
};
use crate::reconciliation::streaming::TableStreamer;
use crate::reports::ReportQueue;
use crate::sync::batch::bind_row_value;
use crate::sync::bootstrap::fetch_v3_table_chunk;
use crate::sync::lock::DistributedSyncLock;
use sqlx::MySqlPool;
use std::collections::{HashSet, VecDeque};
use std::time::Instant;
use uuid::Uuid;

pub struct ReconciliationEngine {
    source_pool: MySqlPool,
    target_pool: MySqlPool,
    target_schema: String,
    control_db: String,
    source_db: String,
    periodo_activo: u32,
}

impl ReconciliationEngine {
    pub fn new(
        source_pool: MySqlPool,
        target_pool: MySqlPool,
        target_schema: String,
        control_db: String,
        source_db: String,
        periodo_activo: u32,
    ) -> Self {
        Self {
            source_pool,
            target_pool,
            target_schema,
            control_db,
            source_db,
            periodo_activo,
        }
    }

    /// Ejecuta reconciliación completa mediante streaming acotado y comparación por clave primaria
    pub async fn reconcile_table(
        &self,
        table: CrmTable,
        batch_size: usize,
        allow_deletes: bool,
        is_dry_run: bool,
    ) -> Result<TableReconciliationStats> {
        let start_time = Instant::now();
        let run_id = Uuid::new_v4();

        tracing::info!(
            table = table.table_name(),
            target_schema = %self.target_schema,
            control_db = %self.control_db,
            batch_size = batch_size,
            allow_deletes = allow_deletes,
            dry_run = is_dry_run,
            run_id = %run_id,
            "Iniciando reconciliación exhaustiva por streaming..."
        );

        let lock_name =
            DistributedSyncLock::generate_lock_name(&self.source_db, &self.target_schema);
        let mut sync_lock = DistributedSyncLock::new(
            self.target_pool.clone(),
            self.control_db.clone(),
            lock_name,
            run_id,
        );

        if !is_dry_run {
            sync_lock.acquire(10).await?;
            AuditLogger::start_run(
                &self.target_pool,
                &self.control_db,
                run_id,
                "reconcile",
                is_dry_run,
            )
            .await?;
        }

        let mut stats = TableReconciliationStats {
            table_name: table.table_name().to_string(),
            ..Default::default()
        };

        let mut source_last_id: u64 = 0;
        let mut target_last_id: u64 = 0;

        let mut source_buffer = VecDeque::new();
        let mut target_buffer = VecDeque::new();

        let mut source_exhausted = false;
        let mut target_exhausted = false;

        loop {
            // Llenar buffer de origen si está vacío
            if source_buffer.is_empty() && !source_exhausted {
                let chunk = TableStreamer::fetch_next_chunk(
                    &self.source_pool,
                    None,
                    table,
                    source_last_id,
                    batch_size,
                    true,
                )
                .await?;

                if chunk.is_empty() {
                    source_exhausted = true;
                } else {
                    if let Some(last) = chunk.last() {
                        if let Some(id) = last.get("id").and_then(|v| v.as_u64()) {
                            source_last_id = id;
                        }
                    }
                    source_buffer.extend(chunk);
                }
            }

            // Llenar buffer de destino si está vacío
            if target_buffer.is_empty() && !target_exhausted {
                let chunk = TableStreamer::fetch_next_chunk(
                    &self.target_pool,
                    Some(&self.target_schema),
                    table,
                    target_last_id,
                    batch_size,
                    false,
                )
                .await?;

                if chunk.is_empty() {
                    target_exhausted = true;
                } else {
                    if let Some(last) = chunk.last() {
                        if let Some(id) = last.get("id").and_then(|v| v.as_u64()) {
                            target_last_id = id;
                        }
                    }
                    target_buffer.extend(chunk);
                }
            }

            // Si ambos extremos están agotados y los buffers vacíos, terminamos la lectura
            if source_buffer.is_empty() && target_buffer.is_empty() {
                break;
            }

            // Comparar cabezas de buffers (mergesort de dos vías por clave primaria)
            let diff_opt = match (source_buffer.front(), target_buffer.front()) {
                (Some(src), Some(tgt)) => {
                    let src_id = src.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
                    let tgt_id = tgt.get("id").and_then(|v| v.as_u64()).unwrap_or(0);

                    if src_id < tgt_id {
                        let src_row = source_buffer.pop_front().unwrap();
                        stats.total_source += 1;
                        stats.inserts += 1;
                        Some(RowDifference::Insert {
                            row_id: src_id,
                            source_row: src_row,
                        })
                    } else if src_id > tgt_id {
                        let tgt_row = target_buffer.pop_front().unwrap();
                        stats.total_target += 1;
                        stats.deletes += 1;
                        Some(RowDifference::Delete {
                            row_id: tgt_id,
                            target_row: tgt_row,
                        })
                    } else {
                        // Mismo ID: comparar hashes
                        let src_row = source_buffer.pop_front().unwrap();
                        let tgt_row = target_buffer.pop_front().unwrap();
                        stats.total_source += 1;
                        stats.total_target += 1;

                        let cols = table.replicated_columns();
                        let diff = RowComparator::compare_rows(&src_row, &tgt_row, cols);
                        match diff {
                            Some(d) => {
                                stats.updates += 1;
                                Some(d)
                            }
                            None => {
                                stats.matched += 1;
                                None
                            }
                        }
                    }
                }
                (Some(_), None) => {
                    // Quedan filas en origen pero no en destino -> Insert
                    let src_row = source_buffer.pop_front().unwrap();
                    let src_id = src_row.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
                    stats.total_source += 1;
                    stats.inserts += 1;
                    Some(RowDifference::Insert {
                        row_id: src_id,
                        source_row: src_row,
                    })
                }
                (None, Some(_)) => {
                    // Quedan filas en destino pero no en origen -> Delete
                    let tgt_row = target_buffer.pop_front().unwrap();
                    let tgt_id = tgt_row.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
                    stats.total_target += 1;
                    stats.deletes += 1;
                    Some(RowDifference::Delete {
                        row_id: tgt_id,
                        target_row: tgt_row,
                    })
                }
                (None, None) => None,
            };

            // Aplicar diferencia si corresponde
            if let Some(diff) = diff_opt {
                if !is_dry_run {
                    self.apply_difference(&diff, table, allow_deletes, run_id)
                        .await?;
                }
            }
        }

        stats.duration_ms = start_time.elapsed().as_millis();

        if !is_dry_run {
            let _ = AuditLogger::finish_run(
                &self.target_pool,
                &self.control_db,
                run_id,
                "success",
                (stats.inserts + stats.updates + stats.deletes) as u32,
                stats.inserts as u32,
                stats.updates as u32,
                stats.deletes as u32,
                stats.matched as u32,
                None,
                Some(serde_json::json!({
                    "duration_ms": stats.duration_ms,
                    "table": stats.table_name,
                    "total_source": stats.total_source,
                    "total_target": stats.total_target,
                    "matched": stats.matched,
                    "inserts": stats.inserts,
                    "updates": stats.updates,
                    "deletes": stats.deletes,
                    "target_schema": self.target_schema,
                })),
            )
            .await;

            sync_lock.release().await?;
        }

        tracing::info!(
            table = stats.table_name,
            total_source = stats.total_source,
            total_target = stats.total_target,
            matched = stats.matched,
            inserts = stats.inserts,
            updates = stats.updates,
            deletes = stats.deletes,
            duration_ms = stats.duration_ms,
            "Reconciliación de tabla completada"
        );

        Ok(stats)
    }

    async fn apply_difference(
        &self,
        diff: &RowDifference,
        table: CrmTable,
        allow_deletes: bool,
        run_id: Uuid,
    ) -> Result<()> {
        let mut tx =
            self.target_pool
                .begin()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Destino Reconcile TX".into(),
                    source: e,
                })?;

        match diff {
            RowDifference::Insert { row_id, source_row } => {
                let cols = table.replicated_columns();
                let col_names = cols
                    .iter()
                    .map(|c| format!("`{}`", c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let placeholders = vec!["?"; cols.len()].join(", ");

                let insert_sql = format!(
                    "INSERT INTO `{}`.`{}` ({}) VALUES ({})",
                    self.target_schema,
                    table.table_name(),
                    col_names,
                    placeholders
                );

                let mut query = sqlx::query(&insert_sql);
                for col in cols {
                    if let Some(val) = source_row.get(col) {
                        query = bind_row_value(query, val);
                    } else {
                        query = query.bind(Option::<String>::None);
                    }
                }

                query
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!(
                            "RECONCILE INSERT {}.{}",
                            self.target_schema,
                            table.table_name()
                        ),
                        source: e,
                    })?;

                let alcance = source_row.extract_scope();

                AuditLogger::log_change(
                    &mut tx,
                    &self.control_db,
                    run_id,
                    table.table_name(),
                    *row_id,
                    CdcAction::Insert,
                    None,
                    Some(&alcance),
                )
                .await?;

                if table == CrmTable::AsignarClientes
                    || table == CrmTable::ClientesCuentas
                    || table == CrmTable::Users
                {
                    ReportQueue::enqueue(
                        &mut tx,
                        &self.control_db,
                        run_id,
                        "sp_refresh_nuevo_gestor",
                        self.periodo_activo,
                        Some(&alcance),
                    )
                    .await?;
                }
            }
            RowDifference::Update {
                row_id,
                source_row,
                target_row,
            } => {
                let cols = table.replicated_columns();
                let pk = table.primary_key();

                let set_clause = cols
                    .iter()
                    .filter(|c| **c != pk)
                    .map(|c| format!("`{}` = ?", c))
                    .collect::<Vec<_>>()
                    .join(", ");

                let update_sql = format!(
                    "UPDATE `{}`.`{}` SET {} WHERE `{}` = ?",
                    self.target_schema,
                    table.table_name(),
                    set_clause,
                    pk
                );

                let mut query = sqlx::query(&update_sql);
                for col in cols {
                    if *col == pk {
                        continue;
                    }
                    if let Some(val) = source_row.get(col) {
                        query = bind_row_value(query, val);
                    } else {
                        query = query.bind(Option::<String>::None);
                    }
                }

                query = query.bind(row_id);

                query
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!(
                            "RECONCILE UPDATE {}.{}",
                            self.target_schema,
                            table.table_name()
                        ),
                        source: e,
                    })?;

                let alcance_ant = target_row.extract_scope();
                let alcance_nue = source_row.extract_scope();

                AuditLogger::log_change(
                    &mut tx,
                    &self.control_db,
                    run_id,
                    table.table_name(),
                    *row_id,
                    CdcAction::Update,
                    Some(&alcance_ant),
                    Some(&alcance_nue),
                )
                .await?;

                if table == CrmTable::AsignarClientes
                    || table == CrmTable::ClientesCuentas
                    || table == CrmTable::Users
                {
                    ReportQueue::enqueue(
                        &mut tx,
                        &self.control_db,
                        run_id,
                        "sp_refresh_nuevo_gestor",
                        self.periodo_activo,
                        Some(&alcance_nue),
                    )
                    .await?;
                }
            }
            RowDifference::Delete { row_id, target_row } => {
                if !allow_deletes {
                    tracing::warn!(
                        table = table.table_name(),
                        row_id = row_id,
                        "Eliminación detectada en reconciliación pero omitida porque allow_deletes=false"
                    );
                    return Ok(());
                }

                let delete_sql = format!(
                    "DELETE FROM `{}`.`{}` WHERE `{}` = ?",
                    self.target_schema,
                    table.table_name(),
                    table.primary_key()
                );

                sqlx::query(&delete_sql)
                    .bind(row_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!(
                            "RECONCILE DELETE {}.{}",
                            self.target_schema,
                            table.table_name()
                        ),
                        source: e,
                    })?;

                let alcance = target_row.extract_scope();

                AuditLogger::log_change(
                    &mut tx,
                    &self.control_db,
                    run_id,
                    table.table_name(),
                    *row_id,
                    CdcAction::Delete,
                    Some(&alcance),
                    None,
                )
                .await?;

                if table == CrmTable::AsignarClientes
                    || table == CrmTable::ClientesCuentas
                    || table == CrmTable::Users
                {
                    ReportQueue::enqueue(
                        &mut tx,
                        &self.control_db,
                        run_id,
                        "sp_refresh_nuevo_gestor",
                        self.periodo_activo,
                        Some(&alcance),
                    )
                    .await?;
                }
            }
        }

        tx.commit()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "Destino Reconcile COMMIT".into(),
                source: e,
            })?;

        Ok(())
    }

    // =========================================================================
    // RECONCILIACIÓN CDC-16 V3 (16 tablas, claves uint/text, hashes deterministas)
    // =========================================================================

    pub async fn reconcile_manifest_v3(
        &self,
        batch_size: usize,
        allow_deletes: bool,
        is_dry_run: bool,
    ) -> Result<Vec<TableReconciliationStats>> {
        DatabaseService::verify_replica_v3_schema(&self.target_pool, &self.target_schema).await?;
        let manifest = ManifestV3::get();
        let mut results = Vec::with_capacity(manifest.ordered_tables.len());
        for &table in &manifest.ordered_tables {
            let stats = self
                .reconcile_table_v3(table, batch_size, allow_deletes, is_dry_run)
                .await?;
            results.push(stats);
        }
        if !is_dry_run {
            let violations = DatabaseService::validate_replica_integrity_16(
                &self.target_pool,
                &self.target_schema,
            )
            .await?;
            if !violations.is_empty() {
                return Err(SyncError::IntegrityValidationFailed(format!(
                    "Integridad referencial tras reconciliación v3 fallida: {}",
                    violations.join("; ")
                ))
                .into());
            }
        }
        Ok(results)
    }

    pub async fn reconcile_table_v3(
        &self,
        table: CrmTable,
        batch_size: usize,
        allow_deletes: bool,
        is_dry_run: bool,
    ) -> Result<TableReconciliationStats> {
        let start_time = Instant::now();
        let run_id = Uuid::new_v4();
        let batch_size = batch_size.clamp(1, 2000);

        DatabaseService::verify_replica_v3_schema(&self.target_pool, &self.target_schema).await?;

        let lock_name =
            DistributedSyncLock::generate_lock_name(&self.source_db, &self.target_schema);
        let mut sync_lock = DistributedSyncLock::new(
            self.target_pool.clone(),
            self.control_db.clone(),
            lock_name,
            run_id,
        );
        if !is_dry_run {
            sync_lock.acquire(10).await?;
            AuditLogger::start_run(
                &self.target_pool,
                &self.control_db,
                run_id,
                "reconcile",
                is_dry_run,
            )
            .await?;
        }

        let res = self
            .reconcile_table_v3_inner(table, batch_size, allow_deletes, is_dry_run, run_id)
            .await;

        let duration_ms = start_time.elapsed().as_millis();
        match res {
            Ok(mut stats) => {
                stats.duration_ms = duration_ms;
                if !is_dry_run {
                    AuditLogger::finish_run(
                        &self.target_pool,
                        &self.control_db,
                        run_id,
                        "success",
                        (stats.inserts + stats.updates + stats.deletes) as u32,
                        stats.inserts as u32,
                        stats.updates as u32,
                        stats.deletes as u32,
                        stats.matched as u32,
                        None,
                        Some(serde_json::json!({
                            "duration_ms": stats.duration_ms,
                            "table": stats.table_name,
                            "total_source": stats.total_source,
                            "total_target": stats.total_target,
                            "matched": stats.matched,
                            "inserts": stats.inserts,
                            "updates": stats.updates,
                            "deletes": stats.deletes,
                            "source_digest": stats.source_digest,
                            "target_digest": stats.target_digest,
                            "hashes_match": stats.hashes_match,
                            "target_schema": self.target_schema,
                        })),
                    )
                    .await?;
                    sync_lock.release().await?;
                }
                Ok(stats)
            }
            Err(e) => {
                if !is_dry_run {
                    let _ = AuditLogger::finish_run(
                        &self.target_pool,
                        &self.control_db,
                        run_id,
                        "failed",
                        0,
                        0,
                        0,
                        0,
                        0,
                        Some(&e.to_string()),
                        Some(serde_json::json!({
                            "table": table.table_name(),
                            "duration_ms": duration_ms,
                            "error": e.to_string(),
                        })),
                    )
                    .await;
                    let _ = sync_lock.release().await;
                }
                Err(e)
            }
        }
    }

    async fn reconcile_table_v3_inner(
        &self,
        table: CrmTable,
        batch_size: usize,
        allow_deletes: bool,
        is_dry_run: bool,
        run_id: Uuid,
    ) -> Result<TableReconciliationStats> {
        let mut src_conn =
            self.source_pool
                .acquire()
                .await
                .map_err(|e| DatabaseError::ConnectionFailed {
                    target: "Origen reconcile v3".into(),
                    source: e,
                })?;
        sqlx::query("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
            .execute(&mut *src_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "SET NAMES reconcile v3".into(),
                source: e,
            })?;
        sqlx::query("SET SESSION time_zone = '+00:00'")
            .execute(&mut *src_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "SET time_zone reconcile v3".into(),
                source: e,
            })?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *src_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "SET REPEATABLE READ reconcile v3".into(),
                source: e,
            })?;
        let mut src_tx = sqlx::Connection::begin_with(
            &mut *src_conn,
            "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
        )
        .await
        .map_err(|e| DatabaseError::TransactionError {
            target: "Consistent snapshot reconcile v3".into(),
            source: e,
        })?;

        let mut tgt_conn =
            self.target_pool
                .acquire()
                .await
                .map_err(|e| DatabaseError::ConnectionFailed {
                    target: "Destino reconcile v3".into(),
                    source: e,
                })?;

        let mut stats = TableReconciliationStats {
            table_name: table.table_name().to_string(),
            ..Default::default()
        };

        let mut source_last_key: Option<CdcKey> = None;
        let mut target_last_key: Option<CdcKey> = None;
        let mut source_buffer = VecDeque::new();
        let mut target_buffer = VecDeque::new();
        let mut source_exhausted = false;
        let mut target_exhausted = false;
        let mut source_acc = TableDigestAccumulator::new();
        let mut target_acc = TableDigestAccumulator::new();
        let mut skip_alias_deletes: HashSet<String> = HashSet::new();

        loop {
            if source_buffer.is_empty() && !source_exhausted {
                let chunk =
                    fetch_v3_table_chunk(&mut src_tx, None, table, &source_last_key, batch_size)
                        .await?;
                if chunk.is_empty() {
                    source_exhausted = true;
                } else {
                    for r in &chunk {
                        let key = r.get_cdc_key(table)?;
                        let digest = compute_spec_row_digest(table, r)?;
                        source_acc.push_row_digest(&digest);
                        source_last_key = Some(key);
                    }
                    source_buffer.extend(chunk);
                }
            }

            if target_buffer.is_empty() && !target_exhausted {
                let chunk = fetch_v3_table_chunk(
                    &mut tgt_conn,
                    Some(&self.target_schema),
                    table,
                    &target_last_key,
                    batch_size,
                )
                .await?;
                if chunk.is_empty() {
                    target_exhausted = true;
                } else {
                    for r in &chunk {
                        let key = r.get_cdc_key(table)?;
                        let digest = compute_spec_row_digest(table, r)?;
                        target_acc.push_row_digest(&digest);
                        target_last_key = Some(key);
                    }
                    target_buffer.extend(chunk);
                }
            }

            if source_buffer.is_empty() && target_buffer.is_empty() {
                break;
            }

            let diff_opt = match (source_buffer.front(), target_buffer.front()) {
                (Some(src), Some(tgt)) => {
                    let src_key = src.get_cdc_key(table)?;
                    let tgt_key = tgt.get_cdc_key(table)?;

                    if src_key < tgt_key {
                        let src_row = source_buffer.pop_front().unwrap();
                        stats.total_source += 1;
                        if table == CrmTable::Notifications {
                            let existing = DatabaseService::fetch_rows_by_cdc_keys(
                                &self.target_pool,
                                Some(&self.target_schema),
                                table,
                                std::slice::from_ref(&src_key),
                            )
                            .await?;
                            if let Some(old_tgt_row) = existing.get(&src_key) {
                                let old_key = old_tgt_row.get_cdc_key(table)?;
                                skip_alias_deletes.insert(old_key.value);
                                stats.updates += 1;
                                Some(RowDifferenceV3::Update {
                                    key: src_key,
                                    source_row: src_row,
                                    target_row: old_tgt_row.clone(),
                                })
                            } else {
                                stats.inserts += 1;
                                Some(RowDifferenceV3::Insert {
                                    key: src_key,
                                    source_row: src_row,
                                })
                            }
                        } else {
                            stats.inserts += 1;
                            Some(RowDifferenceV3::Insert {
                                key: src_key,
                                source_row: src_row,
                            })
                        }
                    } else if src_key > tgt_key {
                        let tgt_row = target_buffer.pop_front().unwrap();
                        stats.total_target += 1;
                        if skip_alias_deletes.remove(tgt_key.as_str()) {
                            None
                        } else {
                            stats.deletes += 1;
                            Some(RowDifferenceV3::Delete {
                                key: tgt_key,
                                target_row: tgt_row,
                            })
                        }
                    } else {
                        let src_row = source_buffer.pop_front().unwrap();
                        let tgt_row = target_buffer.pop_front().unwrap();
                        stats.total_source += 1;
                        stats.total_target += 1;
                        if compute_spec_row_digest(table, &src_row)?
                            != compute_spec_row_digest(table, &tgt_row)?
                        {
                            stats.updates += 1;
                            Some(RowDifferenceV3::Update {
                                key: src_key,
                                source_row: src_row,
                                target_row: tgt_row,
                            })
                        } else {
                            stats.matched += 1;
                            None
                        }
                    }
                }
                (Some(_), None) => {
                    let src_row = source_buffer.pop_front().unwrap();
                    let src_key = src_row.get_cdc_key(table)?;
                    stats.total_source += 1;
                    stats.inserts += 1;
                    Some(RowDifferenceV3::Insert {
                        key: src_key,
                        source_row: src_row,
                    })
                }
                (None, Some(_)) => {
                    let tgt_row = target_buffer.pop_front().unwrap();
                    let tgt_key = tgt_row.get_cdc_key(table)?;
                    stats.total_target += 1;
                    if skip_alias_deletes.remove(tgt_key.as_str()) {
                        None
                    } else {
                        stats.deletes += 1;
                        Some(RowDifferenceV3::Delete {
                            key: tgt_key,
                            target_row: tgt_row,
                        })
                    }
                }
                (None, None) => None,
            };

            if let Some(diff) = diff_opt {
                if !is_dry_run {
                    self.apply_difference_v3(&diff, table, allow_deletes, run_id)
                        .await?;
                }
            }
        }

        src_tx
            .commit()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "Commit snapshot reconcile v3".into(),
                source: e,
            })?;

        let (_, src_hex) = source_acc.finish_hex();
        let (_, tgt_hex) = target_acc.finish_hex();
        stats.hashes_match =
            src_hex == tgt_hex && stats.inserts == 0 && stats.updates == 0 && stats.deletes == 0;
        stats.source_digest = src_hex;
        stats.target_digest = tgt_hex;

        Ok(stats)
    }

    async fn apply_difference_v3(
        &self,
        diff: &RowDifferenceV3,
        table: CrmTable,
        allow_deletes: bool,
        run_id: Uuid,
    ) -> Result<()> {
        let mut tx =
            self.target_pool
                .begin()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Destino Reconcile v3 TX".into(),
                    source: e,
                })?;

        match diff {
            RowDifferenceV3::Insert { key, source_row } => {
                let cols = table.replicated_columns();
                let col_names = cols
                    .iter()
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let placeholders = vec!["?"; cols.len()].join(", ");
                let insert_sql = if table == CrmTable::Notifications {
                    let updates = cols
                        .iter()
                        .map(|c| format!("`{c}` = VALUES(`{c}`)"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(
                        "INSERT INTO `{}`.`{}` ({}) VALUES ({}) ON DUPLICATE KEY UPDATE {}",
                        self.target_schema,
                        table.table_name(),
                        col_names,
                        placeholders,
                        updates
                    )
                } else {
                    format!(
                        "INSERT INTO `{}`.`{}` ({}) VALUES ({})",
                        self.target_schema,
                        table.table_name(),
                        col_names,
                        placeholders
                    )
                };
                let mut query = sqlx::query(&insert_sql);
                for col in cols {
                    if let Some(val) = source_row.get(col) {
                        query = bind_row_value(query, val);
                    } else {
                        query = query.bind(Option::<String>::None);
                    }
                }
                query
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!(
                            "RECONCILE v3 INSERT {}.{}",
                            self.target_schema,
                            table.table_name()
                        ),
                        source: e,
                    })?;
                let alcance = source_row.extract_scope();
                AuditLogger::log_change_v3(
                    &mut tx,
                    &self.control_db,
                    run_id,
                    table.table_name(),
                    key,
                    CdcAction::Insert,
                    None,
                    Some(&alcance),
                )
                .await?;
                if table == CrmTable::AsignarClientes
                    || table == CrmTable::ClientesCuentas
                    || table == CrmTable::Users
                {
                    ReportQueue::enqueue(
                        &mut tx,
                        &self.control_db,
                        run_id,
                        "sp_refresh_nuevo_gestor",
                        self.periodo_activo,
                        Some(&alcance),
                    )
                    .await?;
                }
            }
            RowDifferenceV3::Update {
                key,
                source_row,
                target_row,
            } => {
                let cols = table.replicated_columns();
                let pk = table.primary_key();
                let col_names = cols
                    .iter()
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let placeholders = vec!["?"; cols.len()].join(", ");
                let updates = cols
                    .iter()
                    .filter(|c| table == CrmTable::Notifications || **c != pk)
                    .map(|c| format!("`{c}` = VALUES(`{c}`)"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "INSERT INTO `{}`.`{}` ({}) VALUES ({}) ON DUPLICATE KEY UPDATE {}",
                    self.target_schema,
                    table.table_name(),
                    col_names,
                    placeholders,
                    updates
                );
                let mut query = sqlx::query(&sql);
                for col in cols {
                    if let Some(val) = source_row.get(col) {
                        query = bind_row_value(query, val);
                    } else {
                        query = query.bind(Option::<String>::None);
                    }
                }
                query
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!(
                            "RECONCILE v3 UPDATE {}.{}",
                            self.target_schema,
                            table.table_name()
                        ),
                        source: e,
                    })?;
                let alcance_ant = target_row.extract_scope();
                let alcance_nue = source_row.extract_scope();
                AuditLogger::log_change_v3(
                    &mut tx,
                    &self.control_db,
                    run_id,
                    table.table_name(),
                    key,
                    CdcAction::Update,
                    Some(&alcance_ant),
                    Some(&alcance_nue),
                )
                .await?;
                if table == CrmTable::AsignarClientes
                    || table == CrmTable::ClientesCuentas
                    || table == CrmTable::Users
                {
                    ReportQueue::enqueue(
                        &mut tx,
                        &self.control_db,
                        run_id,
                        "sp_refresh_nuevo_gestor",
                        self.periodo_activo,
                        Some(&alcance_nue),
                    )
                    .await?;
                }
            }
            RowDifferenceV3::Delete { key, target_row } => {
                if !allow_deletes {
                    return Ok(());
                }
                match table.key_kind() {
                    crate::domain::key::CdcKeyKind::Uint => {
                        let id = key.as_u64().ok_or_else(|| {
                            SyncError::IntegrityValidationFailed(
                                "Clave uint inválida en reconcile delete v3".into(),
                            )
                        })?;
                        let del_sql = format!(
                            "DELETE FROM `{}`.`{}` WHERE id = ?",
                            self.target_schema,
                            table.table_name()
                        );
                        sqlx::query(&del_sql).bind(id).execute(&mut *tx).await
                    }
                    crate::domain::key::CdcKeyKind::Text => {
                        let del_sql = format!(
                            "DELETE FROM `{}`.`{}` WHERE id = ? AND BINARY id = BINARY ?",
                            self.target_schema,
                            table.table_name()
                        );
                        sqlx::query(&del_sql)
                            .bind(key.as_str())
                            .bind(key.as_str())
                            .execute(&mut *tx)
                            .await
                    }
                }
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!(
                        "RECONCILE v3 DELETE {}.{}",
                        self.target_schema,
                        table.table_name()
                    ),
                    source: e,
                })?;
                let alcance = target_row.extract_scope();
                AuditLogger::log_change_v3(
                    &mut tx,
                    &self.control_db,
                    run_id,
                    table.table_name(),
                    key,
                    CdcAction::Delete,
                    Some(&alcance),
                    None,
                )
                .await?;
                if table == CrmTable::AsignarClientes
                    || table == CrmTable::ClientesCuentas
                    || table == CrmTable::Users
                {
                    ReportQueue::enqueue(
                        &mut tx,
                        &self.control_db,
                        run_id,
                        "sp_refresh_nuevo_gestor",
                        self.periodo_activo,
                        Some(&alcance),
                    )
                    .await?;
                }
            }
        }

        tx.commit()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "Destino Reconcile v3 COMMIT".into(),
                source: e,
            })?;

        Ok(())
    }
}
