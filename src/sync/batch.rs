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

        // Compute actions against the pre-batch target and then execute a
        // deterministic dependency order.  Inserts/updates flow parent ->
        // child, deletes flow child -> parent.  HashMap iteration used here in
        // the past made commits non-deterministic.
        let identities: Vec<_> = latest_records_by_row.values().cloned().collect();
        let applied = AuditLogger::applied_revisions(
            target_pool,
            control_db,
            origen,
            &snapshot.state.epoch,
            &identities,
        )
        .await?;
        let mut targets = HashMap::new();
        for table in [
            CrmTable::Users,
            CrmTable::ClientesCuentas,
            CrmTable::AsignarClientes,
        ] {
            let ids: Vec<_> = identities
                .iter()
                .filter(|r| {
                    r.tabla == table.table_name()
                        && !applied.contains(&(r.tabla.clone(), r.fila_id, r.revision.clone()))
                })
                .map(|r| r.fila_id)
                .collect();
            for (id, row) in
                DatabaseService::fetch_target_rows_by_pks(target_pool, target_schema, table, &ids)
                    .await?
            {
                targets.insert((table.table_name().to_string(), id), row);
            }
        }
        let mut planned = Vec::with_capacity(latest_records_by_row.len());
        for record in latest_records_by_row.values() {
            let table = match CrmTable::from_name(&record.tabla) {
                Some(t) if t.is_pilot() => t,
                _ => continue,
            };
            if applied.contains(&(
                record.tabla.clone(),
                record.fila_id,
                record.revision.clone(),
            )) {
                // This revision was persisted in a previous committed run.
                // It is an ACK recovery, not a new NoOp: never overwrite the
                // original action/run/timestamp in crm_sync_cdc_revisions.
                planned.push((record.clone(), table, CdcAction::NoOp, None, true));
                continue;
            }
            let target = targets.remove(&(record.tabla.clone(), record.fila_id));
            let source = snapshot
                .source_rows
                .get(&(record.tabla.clone(), record.fila_id));
            let hash_timing = crate::metrics::collector::StageTimer::start("hash_compare", 0);
            let action = match (source, &target) {
                (Some(_), None) => CdcAction::Insert,
                (Some(src), Some(tgt))
                    if RowHasher::calculate_hash(src, table.pilot_columns())
                        != RowHasher::calculate_hash(tgt, table.pilot_columns()) =>
                {
                    CdcAction::Update
                }
                (Some(_), Some(_)) | (None, None) => CdcAction::NoOp,
                (None, Some(_)) => CdcAction::Delete,
            };
            drop(hash_timing);
            planned.push((record.clone(), table, action, target, false));
        }
        planned.sort_by_key(|(_, table, action, _, _)| {
            let order = table.dependency_order();
            match action {
                CdcAction::Delete => 100 - order,
                _ => order,
            }
        });

        for (record, table, action, target_row_opt, already_applied) in planned {
            // Fila correspondiente leída en el snapshot consistente de origen
            let source_row_opt = snapshot
                .source_rows
                .get(&(record.tabla.clone(), record.fila_id));

            match action {
                CdcAction::NoOp => {
                    if let Some(ref mut transaction) = tx {
                        // NoOp is a real consumed revision: persist it so ACK
                        // recovery remains auditable and idempotent.  It never
                        // writes crm_sync_cambios nor enqueues a report.
                        if !already_applied {
                            AuditLogger::log_cdc_revision(
                                transaction,
                                control_db,
                                origen,
                                &snapshot.state.epoch,
                                &record,
                                CdcAction::NoOp,
                                run_id,
                            )
                            .await?;
                        }
                    }
                    result.no_ops += 1;
                    result.confirmed_revisions.push(record.clone());
                }

                CdcAction::Delete => {
                    let alcance_ant = target_row_opt.as_ref().map(|r| r.extract_scope());

                    if let Some(ref mut transaction) = tx {
                        // MariaDB's FK action has already made the current
                        // source assignment NULL.  Use the destination's
                        // pre-delete references to propagate exactly that
                        // state in SQL, without collecting an arbitrary
                        // number of child IDs or ACKing their dirty records.
                        Self::propagate_parent_delete(
                            transaction,
                            target_schema,
                            control_db,
                            run_id,
                            table,
                            record.fila_id,
                        )
                        .await?;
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
                            &record,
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
                            &record,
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

        if let Some(ref mut transaction) = tx {
            Self::validate_referential_integrity(transaction, target_schema).await?;
        }

        // COMMIT atómico en destino
        if let Some(transaction) = tx {
            crate::sync::fault::interrupt_if_requested(
                crate::sync::fault::FaultPoint::BeforeTargetCommit,
            )?;
            let commit_timing = crate::metrics::collector::StageTimer::start("commit", 1);
            transaction
                .commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Destino COMMIT réplica".into(),
                    source: e,
                })?;
            drop(commit_timing);
            tracing::info!(
                run_id = %run_id,
                inserts = result.inserts,
                updates = result.updates,
                deletes = result.deletes,
                no_ops = result.no_ops,
                "COMMIT exitoso en réplica de destino"
            );
            crate::sync::fault::interrupt_if_requested(
                crate::sync::fault::FaultPoint::AfterTargetCommitBeforeAck,
            )?;
        }

        result.total_processed = latest_records_by_row.len();
        Ok(result)
    }

    /// The pilot deliberately does not rely on physical FKs: every commit is
    /// checked explicitly so migrations and existing installations are safe.
    async fn validate_referential_integrity<'a>(
        tx: &mut Transaction<'a, MySql>,
        schema: &str,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("referential_validation", 1);
        let sql = format!(
            "SELECT (SELECT COUNT(*) FROM `{s}`.asignar_clientes a LEFT JOIN `{s}`.clientes_cuentas c ON c.id=a.cliente_cuenta_id WHERE a.cliente_cuenta_id IS NOT NULL AND c.id IS NULL) + (SELECT COUNT(*) FROM `{s}`.asignar_clientes a LEFT JOIN `{s}`.users u ON u.id=a.solicitante_user_id WHERE a.solicitante_user_id IS NOT NULL AND u.id IS NULL) + (SELECT COUNT(*) FROM `{s}`.asignar_clientes a LEFT JOIN `{s}`.users u ON u.id=a.asesor_destino_user_id WHERE a.asesor_destino_user_id IS NOT NULL AND u.id IS NULL) + (SELECT COUNT(*) FROM `{s}`.asignar_clientes a LEFT JOIN `{s}`.users u ON u.id=a.aprobado_por_user_id WHERE a.aprobado_por_user_id IS NOT NULL AND u.id IS NULL) AS violations", s=schema);
        let row = sqlx::query(&sql).fetch_one(&mut **tx).await.map_err(|e| {
            DatabaseError::QueryFailed {
                target: format!("{}.referential_validation", schema),
                source: e,
            }
        })?;
        let violations: i64 =
            sqlx::Row::try_get(&row, "violations").map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.referential_validation.decode", schema),
                source: e,
            })?;
        if violations != 0 {
            return Err(crate::error::SyncError::IntegrityValidationFailed(format!(
                "{} referencias huérfanas antes de COMMIT",
                violations
            ))
            .into());
        }
        Ok(())
    }

    /// Applies the source `ON DELETE SET NULL` semantics to precisely the
    /// assignments that still reference a parent in the replica. SQL performs
    /// this in-place, so a parent with millions of dependents has bounded Rust
    /// memory use and cannot starve behind a 2,000-row page cap.  Child CDC
    /// revisions remain queued and are ACKed only when their own revision is
    /// durably audited later.
    async fn propagate_parent_delete<'a>(
        tx: &mut Transaction<'a, MySql>,
        schema: &str,
        control_db: &str,
        run_id: Uuid,
        parent: CrmTable,
        parent_id: u64,
    ) -> Result<()> {
        let columns: &[&str] = match parent {
            CrmTable::ClientesCuentas => &["cliente_cuenta_id"],
            CrmTable::Users => &[
                "solicitante_user_id",
                "asesor_destino_user_id",
                "aprobado_por_user_id",
            ],
            _ => return Ok(()),
        };
        // One SELECT/UPDATE per deleted parent, not per FK column. This is
        // essential because crm_sync_cambios is unique by (run, table, row): a
        // single assignment can refer to the same user in all three roles.
        let predicate = columns
            .iter()
            .map(|column| format!("`{column}` = ?"))
            .collect::<Vec<_>>()
            .join(" OR ");
        // Full projection snapshots use the same key set for direct and
        // indirect edits. Explicit JSON nulls are retained.
        let old_pairs = CrmTable::AsignarClientes
            .pilot_columns()
            .iter()
            .map(|c| format!("'{c}', `{c}`"))
            .collect::<Vec<_>>()
            .join(", ");
        let new_pairs = CrmTable::AsignarClientes
            .pilot_columns()
            .iter()
            .map(|c| {
                if columns.contains(c) {
                    format!("'{c}', IF(`{c}` = {parent_id}, NULL, `{c}`)")
                } else {
                    format!("'{c}', `{c}`")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let assignments = columns
            .iter()
            .map(|c| format!("`{c}` = IF(`{c}` = {parent_id}, NULL, `{c}`)"))
            .collect::<Vec<_>>()
            .join(", ");
        let audit_sql = format!(
            "INSERT INTO `{control}`.`crm_sync_cambios` (run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc) \
             SELECT ?, 'asignar_clientes', CAST(id AS CHAR), 'UPDATE', \
               JSON_OBJECT({old_pairs}), \
               JSON_OBJECT({new_pairs}), UTC_TIMESTAMP(6) \
             FROM `{schema}`.`asignar_clientes` WHERE {predicate} \
             ON DUPLICATE KEY UPDATE \
               alcance_nuevo = VALUES(alcance_nuevo), \
               fecha_utc = VALUES(fecha_utc)",
            control = control_db,
            schema = schema,
            old_pairs = old_pairs,
            new_pairs = new_pairs,
            predicate = predicate,
        );
        let mut audit = sqlx::query(&audit_sql).bind(run_id.to_string());
        for _ in columns {
            audit = audit.bind(parent_id);
        }
        let audit_timing = crate::metrics::collector::StageTimer::start("audit", 1);
        audit
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cambios referential effect", control_db),
                source: e,
            })?;
        drop(audit_timing);
        let _write_timing = crate::metrics::collector::StageTimer::start("target_write", 1);
        let sql = format!(
            "UPDATE `{schema}`.`asignar_clientes` SET {assignments}, `updated_at` = `updated_at` WHERE {predicate}",
            schema = schema, assignments = assignments, predicate = predicate
        );
        let mut update = sqlx::query(&sql);
        for _ in columns {
            update = update.bind(parent_id);
        }
        update
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.asignar_clientes ON DELETE SET NULL", schema),
                source: e,
            })?;
        Ok(())
    }

    /// Aplica UPSERT selectivo con columnas de proyección del piloto.
    /// Garantiza que columnas no proyectadas (ej. deuda_capital, deuda_total) no se sobrescriban.
    async fn apply_upsert<'a>(
        tx: &mut Transaction<'a, MySql>,
        target_schema: &str,
        table: CrmTable,
        row: &DatabaseRow,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("target_write", 1);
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
        let _timing = crate::metrics::collector::StageTimer::start("target_write", 1);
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
