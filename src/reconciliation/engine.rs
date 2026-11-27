use crate::audit::AuditLogger;
use crate::cdc::contract::CdcAction;
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result};
use crate::reconciliation::comparator::{RowComparator, RowDifference, TableReconciliationStats};
use crate::reconciliation::streaming::TableStreamer;
use crate::reports::ReportQueue;
use crate::sync::batch::bind_row_value;
use crate::sync::lock::DistributedSyncLock;
use sqlx::MySqlPool;
use std::collections::VecDeque;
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
}
