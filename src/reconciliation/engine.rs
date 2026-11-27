use crate::audit::AuditLogger;
use crate::cdc::contract::CdcAction;
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result};
use crate::reconciliation::comparator::{RowComparator, RowDifference, TableReconciliationStats};
use crate::reconciliation::streaming::TableStreamer;
use crate::reports::ReportQueue;
use crate::sync::batch::bind_row_value;
use sqlx::MySqlPool;
use std::collections::VecDeque;
use std::time::Instant;
use uuid::Uuid;

pub struct ReconciliationEngine {
    source_pool: MySqlPool,
    target_pool: MySqlPool,
    periodo_activo: u32,
}

impl ReconciliationEngine {
    pub fn new(source_pool: MySqlPool, target_pool: MySqlPool, periodo_activo: u32) -> Self {
        Self {
            source_pool,
            target_pool,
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
            batch_size = batch_size,
            allow_deletes = allow_deletes,
            dry_run = is_dry_run,
            run_id = %run_id,
            "Iniciando reconciliación exhaustiva por streaming..."
        );

        if !is_dry_run {
            AuditLogger::start_run(&self.target_pool, run_id, "reconcile", is_dry_run).await?;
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

        let mut pending_differences: Vec<RowDifference> = Vec::new();

        loop {
            // Rellenar buffer de origen si está vacío
            if source_buffer.is_empty() && !source_exhausted {
                let chunk = TableStreamer::fetch_next_chunk(
                    &self.source_pool,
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
                        if let Some(pk_val) = last.get_primary_key_string(table.primary_key()) {
                            source_last_id = pk_val.parse::<u64>().unwrap_or(source_last_id + 1);
                        }
                    }
                    stats.total_source += chunk.len();
                    source_buffer.extend(chunk);
                }
            }

            // Rellenar buffer de destino si está vacío
            if target_buffer.is_empty() && !target_exhausted {
                let chunk = TableStreamer::fetch_next_chunk(
                    &self.target_pool,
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
                        if let Some(pk_val) = last.get_primary_key_string(table.primary_key()) {
                            target_last_id = pk_val.parse::<u64>().unwrap_or(target_last_id + 1);
                        }
                    }
                    stats.total_target += chunk.len();
                    target_buffer.extend(chunk);
                }
            }

            if source_buffer.is_empty() && target_buffer.is_empty() {
                break;
            }

            // Comparar cabezas de los dos streams ordenados por PK
            match (source_buffer.front(), target_buffer.front()) {
                (Some(src_row), Some(tgt_row)) => {
                    let src_id = src_row
                        .get_primary_key_string(table.primary_key())
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    let tgt_id = tgt_row
                        .get_primary_key_string(table.primary_key())
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);

                    if src_id < tgt_id {
                        // Fila presente en origen pero ausente en destino -> INSERT
                        let row = source_buffer.pop_front().unwrap();
                        stats.inserts += 1;
                        pending_differences.push(RowDifference::Insert(row));
                    } else if src_id > tgt_id {
                        // Fila en destino pero no en origen -> DELETE (huérfana)
                        let row = target_buffer.pop_front().unwrap();
                        stats.deletes += 1;
                        if allow_deletes {
                            let row_id = tgt_id.to_string();
                            pending_differences.push(RowDifference::Delete {
                                row_id,
                                target_row: row,
                            });
                        }
                    } else {
                        // Mismo ID -> Comparar hash
                        let s_row = source_buffer.pop_front().unwrap();
                        let t_row = target_buffer.pop_front().unwrap();

                        if let Some(diff) =
                            RowComparator::compare_rows(table, &src_id.to_string(), &s_row, &t_row)
                        {
                            stats.updates += 1;
                            pending_differences.push(diff);
                        } else {
                            stats.matched += 1;
                        }
                    }
                }
                (Some(_), None) => {
                    // Quedan filas en origen que no existen en destino
                    let row = source_buffer.pop_front().unwrap();
                    stats.inserts += 1;
                    pending_differences.push(RowDifference::Insert(row));
                }
                (None, Some(_)) => {
                    // Quedan filas en destino que ya no existen en origen
                    let row = target_buffer.pop_front().unwrap();
                    stats.deletes += 1;
                    if allow_deletes {
                        let pk_str = row
                            .get_primary_key_string(table.primary_key())
                            .unwrap_or_default();
                        pending_differences.push(RowDifference::Delete {
                            row_id: pk_str,
                            target_row: row,
                        });
                    }
                }
                (None, None) => break,
            }

            // Aplicar lote de diferencias acumuladas si no es simulación
            if !is_dry_run && pending_differences.len() >= batch_size {
                self.apply_differences(table, run_id, &pending_differences)
                    .await?;
                pending_differences.clear();
            }
        }

        // Aplicar remanente de diferencias
        if !is_dry_run && !pending_differences.len() > 0 {
            self.apply_differences(table, run_id, &pending_differences)
                .await?;
        }

        if !is_dry_run {
            let duracion = start_time.elapsed().as_millis();
            let _ = AuditLogger::finish_run(
                &self.target_pool,
                run_id,
                "success",
                (stats.total_source + stats.total_target) as u32,
                stats.inserts as u32,
                stats.updates as u32,
                stats.deletes as u32,
                stats.matched as u32,
                None,
                Some(serde_json::json!({
                    "duracion_ms": duracion,
                    "table": table.table_name(),
                })),
            )
            .await;
        }

        tracing::info!(
            table = table.table_name(),
            source_rows = stats.total_source,
            target_rows = stats.total_target,
            matched = stats.matched,
            inserts = stats.inserts,
            updates = stats.updates,
            deletes = stats.deletes,
            elapsed_ms = start_time.elapsed().as_millis(),
            "Reconciliación de tabla completada"
        );

        Ok(stats)
    }

    async fn apply_differences(
        &self,
        table: CrmTable,
        run_id: Uuid,
        diffs: &[RowDifference],
    ) -> Result<()> {
        let mut tx =
            self.target_pool
                .begin()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Reconciliación destino".into(),
                    source: e,
                })?;

        for diff in diffs {
            match diff {
                RowDifference::Insert(row) => {
                    let cols = table.replicated_columns();
                    let col_names = cols.join(", ");
                    let placeholders = vec!["?"; cols.len()].join(", ");

                    let insert_sql = format!(
                        "INSERT INTO `{}` ({}) VALUES ({})",
                        table.table_name(),
                        col_names,
                        placeholders
                    );

                    let mut query = sqlx::query(&insert_sql);
                    for col in cols {
                        if let Some(val) = row.get(col) {
                            query = bind_row_value(query, val);
                        } else {
                            query = query.bind(Option::<String>::None);
                        }
                    }

                    query
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!("RECONCILE INSERT {}", table.table_name()),
                            source: e,
                        })?;

                    let pk_val = row
                        .get_primary_key_string(table.primary_key())
                        .unwrap_or_default();
                    let alcance = row.extract_scope();

                    AuditLogger::log_change(
                        &mut tx,
                        run_id,
                        table.table_name(),
                        &pk_val,
                        CdcAction::Insert,
                        None,
                        Some(&alcance),
                    )
                    .await?;

                    if table == CrmTable::AsignarClientes || table == CrmTable::ClientesCuentas {
                        ReportQueue::enqueue(
                            &mut tx,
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
                        "UPDATE `{}` SET {} WHERE `{}` = ?",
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
                            target: format!("RECONCILE UPDATE {}", table.table_name()),
                            source: e,
                        })?;

                    let alcance_ant = target_row.extract_scope();
                    let alcance_nue = source_row.extract_scope();

                    AuditLogger::log_change(
                        &mut tx,
                        run_id,
                        table.table_name(),
                        row_id,
                        CdcAction::Update,
                        Some(&alcance_ant),
                        Some(&alcance_nue),
                    )
                    .await?;

                    if table == CrmTable::AsignarClientes || table == CrmTable::ClientesCuentas {
                        ReportQueue::enqueue(
                            &mut tx,
                            run_id,
                            "sp_refresh_nuevo_gestor",
                            self.periodo_activo,
                            Some(&alcance_nue),
                        )
                        .await?;
                    }
                }
                RowDifference::Delete { row_id, target_row } => {
                    let delete_sql = format!(
                        "DELETE FROM `{}` WHERE `{}` = ?",
                        table.table_name(),
                        table.primary_key()
                    );

                    sqlx::query(&delete_sql)
                        .bind(row_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!("RECONCILE DELETE {}", table.table_name()),
                            source: e,
                        })?;

                    let alcance_ant = target_row.extract_scope();

                    AuditLogger::log_change(
                        &mut tx,
                        run_id,
                        table.table_name(),
                        row_id,
                        CdcAction::Delete,
                        Some(&alcance_ant),
                        None,
                    )
                    .await?;

                    if table == CrmTable::AsignarClientes || table == CrmTable::ClientesCuentas {
                        ReportQueue::enqueue(
                            &mut tx,
                            run_id,
                            "sp_refresh_nuevo_gestor",
                            self.periodo_activo,
                            Some(&alcance_ant),
                        )
                        .await?;
                    }
                }
            }
        }

        tx.commit()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "Reconciliación COMMIT".into(),
                source: e,
            })?;

        Ok(())
    }
}
