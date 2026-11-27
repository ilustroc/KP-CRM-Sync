use crate::audit::AuditLogger;
use crate::cdc::contract::{CdcAction, CdcRecord, CdcSnapshotBatch};
use crate::database::DatabaseService;
use crate::domain::hash::RowHasher;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result};
use crate::reports::ReportQueue;
use sqlx::{MySql, MySqlPool, Transaction};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug, Default, Clone)]
pub struct BatchResult {
    pub total_processed: usize,
    pub inserts: usize,
    pub updates: usize,
    pub deletes: usize,
    pub no_ops: usize,
    pub confirmed_revisions: Vec<CdcRecord>,
}

pub struct BatchProcessor;

impl BatchProcessor {
    /// Procesa un lote consistente de captura CDC de forma transaccional e idempotente
    #[allow(clippy::too_many_arguments)]
    pub async fn process_snapshot_batch(
        target_pool: &MySqlPool,
        target_schema: &str,
        control_db: &str,
        origen: &str,
        snapshot: &CdcSnapshotBatch,
        run_id: Uuid,
        periodo_activo: u32,
        is_dry_run: bool,
    ) -> Result<BatchResult> {
        let mut result = BatchResult::default();
        if snapshot.records.is_empty() {
            return Ok(result);
        }

        // Deduplicar dentro del lote: si la misma fila aparece varias veces, conservar la última revisión
        let mut latest_records_by_row: HashMap<(String, u64), CdcRecord> = HashMap::new();
        for record in &snapshot.records {
            let key = (record.tabla.clone(), record.fila_id);
            latest_records_by_row.insert(key, record.clone());
        }

        // Abrir transacción en destino (MySQL VPS)
        let mut tx: Option<Transaction<'_, MySql>> = if !is_dry_run {
            Some(
                target_pool
                    .begin()
                    .await
                    .map_err(|e| DatabaseError::TransactionError {
                        target: "Destino MySQL réplica".into(),
                        source: e,
                    })?,
            )
        } else {
            None
        };

        for record in latest_records_by_row.values() {
            let table = match CrmTable::from_name(&record.tabla) {
                Some(t) if t.is_pilot() => t,
                _ => {
                    tracing::warn!(
                        table = record.tabla,
                        "Tabla no autorizada o no contemplada en el piloto CDC, ignorando"
                    );
                    continue;
                }
            };

            // 1. Verificar idempotencia persistente: ¿Ya aplicamos esta revisión en una ejecución anterior?
            if AuditLogger::is_revision_applied(
                target_pool,
                control_db,
                origen,
                &snapshot.state.epoch,
                &record.tabla,
                record.fila_id,
                &record.revision,
            )
            .await?
            {
                tracing::debug!(
                    table = record.tabla,
                    fila_id = record.fila_id,
                    revision = record.revision,
                    "Revisión ya aplicada previamente, marcando para confirmación"
                );
                result.confirmed_revisions.push(record.clone());
                result.no_ops += 1;
                continue;
            }

            // 2. Obtener estado actual en destino (réplica sombra o réplica destino)
            let target_row_opt = DatabaseService::fetch_target_row_by_pk(
                target_pool,
                target_schema,
                table,
                record.fila_id,
            )
            .await?;

            // 3. Fila correspondiente leída en el snapshot consistente de origen
            let source_row_opt = snapshot
                .source_rows
                .get(&(record.tabla.clone(), record.fila_id));

            // 4. Determinar acción comparando existencia y contenido
            let action = match (source_row_opt, &target_row_opt) {
                (Some(_src), None) => CdcAction::Insert,
                (Some(src), Some(tgt)) => {
                    let cols = table.pilot_columns();
                    let hash_src = RowHasher::calculate_hash(src, cols);
                    let hash_tgt = RowHasher::calculate_hash(tgt, cols);

                    if hash_src != hash_tgt {
                        CdcAction::Update
                    } else {
                        CdcAction::NoOp
                    }
                }
                (None, Some(_tgt)) => CdcAction::Delete,
                (None, None) => CdcAction::NoOp, // Ya eliminada o no existente
            };

            match action {
                CdcAction::NoOp => {
                    result.no_ops += 1;
                    result.confirmed_revisions.push(record.clone());
                }

                CdcAction::Delete => {
                    let alcance_ant = target_row_opt.as_ref().map(|r| r.extract_scope());

                    if let Some(ref mut transaction) = tx {
                        // Ejecutar DELETE en réplica
                        Self::apply_delete(transaction, target_schema, table, record.fila_id)
                            .await?;

                        // Registrar auditoría con ON DUPLICATE KEY UPDATE para soportar cambios múltiples en el mismo run
                        AuditLogger::log_change(
                            transaction,
                            control_db,
                            run_id,
                            table.table_name(),
                            record.fila_id,
                            CdcAction::Delete,
                            alcance_ant.as_ref(),
                            None,
                        )
                        .await?;

                        // Registrar revisión CDC en idempotencia
                        AuditLogger::log_cdc_revision(
                            transaction,
                            control_db,
                            origen,
                            &snapshot.state.epoch,
                            record,
                            CdcAction::Delete,
                            run_id,
                        )
                        .await?;

                        // Encolar reporte si la tabla afecta gestores o cartera
                        if table == CrmTable::AsignarClientes
                            || table == CrmTable::ClientesCuentas
                            || table == CrmTable::Users
                        {
                            ReportQueue::enqueue(
                                transaction,
                                control_db,
                                run_id,
                                "sp_refresh_nuevo_gestor",
                                periodo_activo,
                                alcance_ant.as_ref(),
                            )
                            .await?;
                        }
                    }

                    result.deletes += 1;
                    result.confirmed_revisions.push(record.clone());
                }

                CdcAction::Insert | CdcAction::Update => {
                    let source_row =
                        source_row_opt.expect("Fila origen debe existir para insert/update");
                    let alcance_ant = target_row_opt.as_ref().map(|r| r.extract_scope());
                    let alcance_nue = source_row.extract_scope();

                    if let Some(ref mut transaction) = tx {
                        // Aplicar UPSERT selectivo (solo columnas proyectadas, sin pisar no proyectadas)
                        Self::apply_upsert(transaction, target_schema, table, source_row).await?;

                        // Registrar auditoría
                        AuditLogger::log_change(
                            transaction,
                            control_db,
                            run_id,
                            table.table_name(),
                            record.fila_id,
                            action,
                            alcance_ant.as_ref(),
                            Some(&alcance_nue),
                        )
                        .await?;

                        // Registrar revisión CDC en idempotencia
                        AuditLogger::log_cdc_revision(
                            transaction,
                            control_db,
                            origen,
                            &snapshot.state.epoch,
                            record,
                            action,
                            run_id,
                        )
                        .await?;

                        // Encolar reporte
                        if table == CrmTable::AsignarClientes
                            || table == CrmTable::ClientesCuentas
                            || table == CrmTable::Users
                        {
                            ReportQueue::enqueue(
                                transaction,
                                control_db,
                                run_id,
                                "sp_refresh_nuevo_gestor",
                                periodo_activo,
                                Some(&alcance_nue),
                            )
                            .await?;
                        }
                    }

                    if action == CdcAction::Insert {
                        result.inserts += 1;
                    } else {
                        result.updates += 1;
                    }
                    result.confirmed_revisions.push(record.clone());
                }
            }
        }

        // COMMIT atómico en destino
        if let Some(transaction) = tx {
            transaction
                .commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Destino COMMIT réplica".into(),
                    source: e,
                })?;
            tracing::info!(
                run_id = %run_id,
                inserts = result.inserts,
                updates = result.updates,
                deletes = result.deletes,
                no_ops = result.no_ops,
                "COMMIT exitoso en réplica de destino"
            );
        }

        result.total_processed = latest_records_by_row.len();
        Ok(result)
    }

    /// Aplica UPSERT selectivo con columnas de proyección del piloto.
    /// Garantiza que columnas no proyectadas (ej. deuda_capital, deuda_total) no se sobrescriban.
    async fn apply_upsert<'a>(
        tx: &mut Transaction<'a, MySql>,
        target_schema: &str,
        table: CrmTable,
        row: &DatabaseRow,
    ) -> Result<()> {
        let cols = table.pilot_columns();
        let pk = table.primary_key();
        let col_names = cols
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");
        let placeholders = vec!["?"; cols.len()].join(", ");

        let updates = cols
            .iter()
            .filter(|c| **c != pk)
            .map(|c| format!("`{}` = VALUES(`{}`)", c, c))
            .collect::<Vec<_>>()
            .join(", ");

        let upsert_sql = format!(
            "INSERT INTO `{}`.`{}` ({}) VALUES ({}) ON DUPLICATE KEY UPDATE {}",
            target_schema,
            table.table_name(),
            col_names,
            placeholders,
            updates
        );

        let mut query = sqlx::query(&upsert_sql);
        for col in cols {
            if let Some(val) = row.get(col) {
                query = bind_row_value(query, val);
            } else {
                query = query.bind(Option::<String>::None);
            }
        }

        query
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.{}", target_schema, table.table_name()),
                source: e,
            })?;

        Ok(())
    }

    /// Aplica eliminación física por clave primaria en la réplica
    async fn apply_delete<'a>(
        tx: &mut Transaction<'a, MySql>,
        target_schema: &str,
        table: CrmTable,
        fila_id: u64,
    ) -> Result<()> {
        let delete_sql = format!(
            "DELETE FROM `{}`.`{}` WHERE `{}` = ?",
            target_schema,
            table.table_name(),
            table.primary_key()
        );

        sqlx::query(&delete_sql)
            .bind(fila_id)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("DELETE {}.{}", target_schema, table.table_name()),
                source: e,
            })?;

        Ok(())
    }
}

pub fn bind_row_value<'q>(
    query: sqlx::query::Query<'q, MySql, sqlx::mysql::MySqlArguments>,
    val: &'q crate::domain::row::RowValue,
) -> sqlx::query::Query<'q, MySql, sqlx::mysql::MySqlArguments> {
    use crate::domain::row::RowValue;
    match val {
        RowValue::Null => query.bind(Option::<String>::None),
        RowValue::Boolean(b) => query.bind(*b),
        RowValue::Integer(i) => query.bind(*i),
        RowValue::Unsigned(u) => query.bind(*u),
        RowValue::Decimal(d) => query.bind(*d),
        RowValue::Float(f) => query.bind(*f),
        RowValue::Text(s) => query.bind(s),
        RowValue::Date(d) => query.bind(*d),
        RowValue::DateTime(dt) => query.bind(*dt),
        RowValue::Json(j) => query.bind(j),
    }
}
