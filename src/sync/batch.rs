use crate::audit::AuditLogger;
use crate::cdc::contract::{CdcAction, CdcRecord};
use crate::database::DatabaseService;
use crate::domain::hash::RowHasher;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result};
use crate::reports::ReportQueue;
use sqlx::{MySql, MySqlPool, Transaction};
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
    /// Procesa un lote de cambios CDC de forma transaccional e idempotente
    pub async fn process_batch(
        source_pool: &MySqlPool,
        target_pool: &MySqlPool,
        run_id: Uuid,
        records: &[CdcRecord],
        periodo_activo: u32,
        is_dry_run: bool,
    ) -> Result<BatchResult> {
        let mut result = BatchResult::default();
        if records.is_empty() {
            return Ok(result);
        }

        // Deduplicar dentro del lote: si la misma fila aparece varias veces, conservar la última revisión
        let mut latest_records_by_row: std::collections::HashMap<(String, String), CdcRecord> =
            std::collections::HashMap::new();

        for record in records {
            let key = (record.table.clone(), record.row_id.clone());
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
            let table = match CrmTable::from_name(&record.table) {
                Some(t) => t,
                None => {
                    tracing::warn!(
                        table = record.table,
                        "Tabla no reconocida en adaptador, omitiendo"
                    );
                    continue;
                }
            };

            // 1. Verificar idempotencia persistente: ¿Ya aplicamos esta revisión en una ejecución anterior?
            if AuditLogger::is_revision_applied(target_pool, &record.table, &record.revision_id)
                .await?
            {
                tracing::debug!(
                    table = record.table,
                    row_id = record.row_id,
                    revision = record.revision_id,
                    "Revisión ya aplicada previamente, marcando para confirmación"
                );
                result.confirmed_revisions.push(record.clone());
                result.no_ops += 1;
                continue;
            }

            // 2. Obtener estado actual en destino
            let target_row_opt =
                DatabaseService::fetch_target_row_by_pk(target_pool, table, &record.row_id).await?;

            // 3. Determinar acción real contra la réplica
            match record.action {
                CdcAction::Delete => {
                    if let Some(target_row) = target_row_opt {
                        let alcance_ant = target_row.extract_scope();

                        if let Some(ref mut transaction) = tx {
                            // Ejecutar DELETE en réplica
                            let delete_sql = format!(
                                "DELETE FROM `{}` WHERE `{}` = ?",
                                table.table_name(),
                                table.primary_key()
                            );
                            sqlx::query(&delete_sql)
                                .bind(&record.row_id)
                                .execute(&mut **transaction)
                                .await
                                .map_err(|e| DatabaseError::QueryFailed {
                                    target: format!("DELETE {}", table.table_name()),
                                    source: e,
                                })?;

                            // Registrar auditoría
                            AuditLogger::log_change(
                                transaction,
                                run_id,
                                table.table_name(),
                                &record.row_id,
                                CdcAction::Delete,
                                Some(&alcance_ant),
                                None,
                            )
                            .await?;

                            // Registrar revisión CDC
                            AuditLogger::log_cdc_revision(transaction, record, run_id).await?;

                            // Encolar reporte si la tabla afecta gestores o cartera
                            if table == CrmTable::AsignarClientes
                                || table == CrmTable::ClientesCuentas
                            {
                                ReportQueue::enqueue(
                                    transaction,
                                    run_id,
                                    "sp_refresh_nuevo_gestor",
                                    periodo_activo,
                                    Some(&alcance_ant),
                                )
                                .await?;
                            }
                        }

                        result.deletes += 1;
                    } else {
                        result.no_ops += 1;
                    }
                    result.confirmed_revisions.push(record.clone());
                }
                CdcAction::Insert | CdcAction::Update => {
                    // Obtener fila fresca desde el origen (MariaDB)
                    let source_row_opt =
                        DatabaseService::fetch_source_row_by_pk(source_pool, table, &record.row_id)
                            .await?;

                    let source_row = match source_row_opt {
                        Some(row) => row,
                        None => {
                            // La fila fue eliminada en origen antes de que el CDC la procesara
                            tracing::warn!(
                                table = record.table,
                                row_id = record.row_id,
                                "Fila no encontrada en origen al procesar CDC (posible borrado concurrente)"
                            );
                            result.no_ops += 1;
                            result.confirmed_revisions.push(record.clone());
                            continue;
                        }
                    };

                    let columns = table.replicated_columns();
                    let source_hash = RowHasher::compute_hash(&source_row, columns);

                    if let Some(target_row) = target_row_opt {
                        let target_hash = RowHasher::compute_hash(&target_row, columns);

                        if source_hash == target_hash {
                            // No hay diferencias en las columnas autorizadas
                            if let Some(ref mut transaction) = tx {
                                AuditLogger::log_cdc_revision(transaction, record, run_id).await?;
                            }
                            result.no_ops += 1;
                        } else {
                            // Actualizar fila
                            let alcance_ant = target_row.extract_scope();
                            let alcance_nue = source_row.extract_scope();

                            if let Some(ref mut transaction) = tx {
                                Self::apply_update(transaction, table, &source_row).await?;

                                AuditLogger::log_change(
                                    transaction,
                                    run_id,
                                    table.table_name(),
                                    &record.row_id,
                                    CdcAction::Update,
                                    Some(&alcance_ant),
                                    Some(&alcance_nue),
                                )
                                .await?;

                                AuditLogger::log_cdc_revision(transaction, record, run_id).await?;

                                if table == CrmTable::AsignarClientes
                                    || table == CrmTable::ClientesCuentas
                                {
                                    ReportQueue::enqueue(
                                        transaction,
                                        run_id,
                                        "sp_refresh_nuevo_gestor",
                                        periodo_activo,
                                        Some(&alcance_nue),
                                    )
                                    .await?;
                                }
                            }
                            result.updates += 1;
                        }
                    } else {
                        // Inserción nueva en réplica
                        let alcance_nue = source_row.extract_scope();

                        if let Some(ref mut transaction) = tx {
                            Self::apply_insert(transaction, table, &source_row).await?;

                            AuditLogger::log_change(
                                transaction,
                                run_id,
                                table.table_name(),
                                &record.row_id,
                                CdcAction::Insert,
                                None,
                                Some(&alcance_nue),
                            )
                            .await?;

                            AuditLogger::log_cdc_revision(transaction, record, run_id).await?;

                            if table == CrmTable::AsignarClientes
                                || table == CrmTable::ClientesCuentas
                            {
                                ReportQueue::enqueue(
                                    transaction,
                                    run_id,
                                    "sp_refresh_nuevo_gestor",
                                    periodo_activo,
                                    Some(&alcance_nue),
                                )
                                .await?;
                            }
                        }
                        result.inserts += 1;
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

    async fn apply_insert<'a>(
        tx: &mut Transaction<'a, MySql>,
        table: CrmTable,
        row: &DatabaseRow,
    ) -> Result<()> {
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
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("INSERT {}", table.table_name()),
                source: e,
            })?;

        Ok(())
    }

    async fn apply_update<'a>(
        tx: &mut Transaction<'a, MySql>,
        table: CrmTable,
        row: &DatabaseRow,
    ) -> Result<()> {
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
            if let Some(val) = row.get(col) {
                query = bind_row_value(query, val);
            } else {
                query = query.bind(Option::<String>::None);
            }
        }

        if let Some(pk_val) = row.get(pk) {
            query = bind_row_value(query, pk_val);
        } else {
            return Err(DatabaseError::QueryFailed {
                target: table.table_name().into(),
                source: sqlx::Error::RowNotFound,
            }
            .into());
        }

        query
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("UPDATE {}", table.table_name()),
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
