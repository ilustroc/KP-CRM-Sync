use crate::config::AppConfig;
use crate::database::DatabaseService;
use crate::error::{DatabaseError, Result};
use crate::sync::lock::DistributedSyncLock;
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, Row};
use std::collections::HashMap;
use std::time::Instant;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsersEmailBackfillSummary {
    pub scanned_source: u64,
    pub matched_target: u64,
    pub updated: u64,
    pub already_synced: u64,
    pub missing_in_target: u64,
    pub null_emails: u64,
    pub batches: u64,
    pub dry_run: bool,
    pub elapsed_ms: u128,
}

/// Motor de carga inicial idempotente de `users.email` (RUST-PROD-02).
/// Vincula usuarios existentes exclusivamente por `id` original mediante paginación secuencial
/// por clave primaria (`WHERE id > ? ORDER BY id ASC LIMIT ?`), sin reconstruir la réplica ni
/// exponer correos completos en logs o métricas.
pub struct UsersEmailBackfill;

impl UsersEmailBackfill {
    pub async fn run(
        source_pool: &MySqlPool,
        target_pool: &MySqlPool,
        config: &AppConfig,
        batch_size: usize,
        is_dry_run: bool,
    ) -> Result<UsersEmailBackfillSummary> {
        let start = Instant::now();
        let batch_size = batch_size.clamp(1, 2000);

        DatabaseService::verify_replica_v3_schema(target_pool, &config.target_schema).await?;

        let mut sync_lock = if !is_dry_run {
            let lock_name = DistributedSyncLock::generate_lock_name(
                &config.source_db_name,
                &config.target_schema,
            );
            let mut lock = DistributedSyncLock::new(
                target_pool.clone(),
                config.control_db.clone(),
                lock_name,
                uuid::Uuid::new_v4(),
            );
            lock.acquire(10).await?;
            Some(lock)
        } else {
            None
        };

        let result = Self::run_batches(source_pool, target_pool, config, batch_size, is_dry_run)
            .await
            .map(|mut s| {
                s.elapsed_ms = start.elapsed().as_millis();
                s
            });

        if let Some(lock) = sync_lock.as_mut() {
            let _ = lock.release().await;
        }

        if let Ok(ref summary) = result {
            tracing::info!(
                scanned_source = summary.scanned_source,
                matched_target = summary.matched_target,
                updated = summary.updated,
                already_synced = summary.already_synced,
                missing_in_target = summary.missing_in_target,
                null_emails = summary.null_emails,
                batches = summary.batches,
                dry_run = summary.dry_run,
                elapsed_ms = summary.elapsed_ms,
                "Backfill idempotente de users.email finalizado"
            );
        }

        result
    }

    async fn run_batches(
        source_pool: &MySqlPool,
        target_pool: &MySqlPool,
        config: &AppConfig,
        batch_size: usize,
        is_dry_run: bool,
    ) -> Result<UsersEmailBackfillSummary> {
        let mut summary = UsersEmailBackfillSummary {
            dry_run: is_dry_run,
            ..Default::default()
        };
        let mut last_id: u64 = 0;

        loop {
            let source_rows =
                sqlx::query("SELECT id, email FROM users WHERE id > ? ORDER BY id ASC LIMIT ?")
                    .bind(last_id)
                    .bind(batch_size as u64)
                    .fetch_all(source_pool)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: "source.users email backfill".into(),
                        source: e,
                    })?;

            if source_rows.is_empty() {
                break;
            }
            summary.batches += 1;

            let mut batch_pairs: Vec<(u64, Option<String>)> = Vec::with_capacity(source_rows.len());
            for row in source_rows {
                let id: u64 = row.try_get("id").map_err(|e| DatabaseError::QueryFailed {
                    target: "source.users.id".into(),
                    source: e,
                })?;
                let email: Option<String> =
                    row.try_get("email")
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: "source.users.email".into(),
                            source: e,
                        })?;
                if email.is_none() {
                    summary.null_emails += 1;
                }
                last_id = id;
                batch_pairs.push((id, email));
            }
            summary.scanned_source += batch_pairs.len() as u64;

            let placeholders = vec!["?"; batch_pairs.len()].join(",");
            let target_sql = format!(
                "SELECT id, email FROM `{}`.`users` WHERE id IN ({})",
                config.target_schema, placeholders
            );
            let mut target_q = sqlx::query(&target_sql);
            for (id, _) in &batch_pairs {
                target_q = target_q.bind(*id);
            }
            let target_rows =
                target_q
                    .fetch_all(target_pool)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{}.users email lookup", config.target_schema),
                        source: e,
                    })?;

            let mut target_map: HashMap<u64, Option<String>> =
                HashMap::with_capacity(target_rows.len());
            for row in target_rows {
                let id: u64 = row.try_get("id").map_err(|e| DatabaseError::QueryFailed {
                    target: "target.users.id".into(),
                    source: e,
                })?;
                let email: Option<String> =
                    row.try_get("email")
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: "target.users.email".into(),
                            source: e,
                        })?;
                target_map.insert(id, email);
            }

            let mut to_update: Vec<(u64, Option<String>)> = Vec::new();
            for (id, src_email) in batch_pairs {
                match target_map.get(&id) {
                    None => {
                        summary.missing_in_target += 1;
                    }
                    Some(tgt_email) => {
                        summary.matched_target += 1;
                        if tgt_email != &src_email {
                            to_update.push((id, src_email));
                        } else {
                            summary.already_synced += 1;
                        }
                    }
                }
            }

            if to_update.is_empty() {
                continue;
            }

            if is_dry_run {
                summary.updated += to_update.len() as u64;
                continue;
            }

            let mut tx =
                target_pool
                    .begin()
                    .await
                    .map_err(|e| DatabaseError::TransactionError {
                        target: format!("{}.users email backfill tx", config.target_schema),
                        source: e,
                    })?;

            let update_sql = format!(
                "UPDATE `{}`.`users` SET `email` = ? WHERE `id` = ? AND NOT (`email` <=> ?)",
                config.target_schema
            );
            for (id, src_email) in to_update {
                let res = sqlx::query(&update_sql)
                    .bind(&src_email)
                    .bind(id)
                    .bind(&src_email)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{}.users email update", config.target_schema),
                        source: e,
                    })?;
                if res.rows_affected() > 0 {
                    summary.updated += 1;
                } else {
                    summary.already_synced += 1;
                }
            }

            tx.commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{}.users email backfill commit", config.target_schema),
                    source: e,
                })?;
        }

        Ok(summary)
    }
}
