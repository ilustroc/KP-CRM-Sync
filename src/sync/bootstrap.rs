use crate::audit::logger::AuditLogger;
use crate::cdc::consumer::{MariaDbCdcV3Reader, MariaDbDirtyTableReader};
use crate::cdc::contract::CdcSourceReader;
use crate::config::{AppConfig, CdcProtocol};
use crate::database::DatabaseService;
use crate::domain::key::{CdcKey, CdcKeyKind};
use crate::domain::manifest::{compute_spec_row_digest, ManifestV3, TableDigestAccumulator};
use crate::domain::row::{DatabaseRow, RowValue};
use crate::domain::table::CrmTable;
use crate::error::{CdcError, DatabaseError, Result, SyncError};
use crate::sync::batch::bind_row_value;
use crate::sync::lock::DistributedSyncLock;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use sqlx::{MySqlPool, Row};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct BootstrapSummary {
    pub run_id: Uuid,
    pub epoch: String,
    pub manifest_sha256: String,
    pub users_count: usize,
    pub clientes_cuentas_count: usize,
    pub asignar_clientes_count: usize,
    pub total_rows: usize,
    pub duration_ms: u128,
    pub dry_run: bool,
    pub table_counts: BTreeMap<String, usize>,
    pub table_hashes: BTreeMap<String, String>,
    pub monetary_totals: serde_json::Value,
}

pub struct BootstrapEngine {
    source_pool: MySqlPool,
    target_pool: MySqlPool,
    config: AppConfig,
}

impl BootstrapEngine {
    pub fn new(source_pool: MySqlPool, target_pool: MySqlPool, config: AppConfig) -> Self {
        Self {
            source_pool,
            target_pool,
            config,
        }
    }

    /// Ejecuta el proceso de carga y validación de baseline inicial
    pub async fn run_bootstrap(
        &self,
        batch_size: usize,
        is_dry_run: bool,
    ) -> Result<BootstrapSummary> {
        if self.config.protocol == CdcProtocol::V3 {
            return self
                .run_bootstrap_v3(batch_size.clamp(1, 2000), is_dry_run)
                .await;
        }
        let run_id = Uuid::new_v4();
        let start_time = Instant::now();

        tracing::info!(
            run_id = %run_id,
            mode = "bootstrap",
            dry_run = is_dry_run,
            target_schema = %self.config.target_schema,
            control_db = %self.config.control_db,
            batch_size = batch_size,
            "Iniciando proceso de bootstrap de baseline inicial..."
        );

        // 1. Adquirir bloqueo exclusivo distribuido compartido con sync y reconcile
        let lock_name = DistributedSyncLock::generate_lock_name(
            &self.config.source_db_name,
            &self.config.target_schema,
        );
        let mut sync_lock = DistributedSyncLock::new(
            self.target_pool.clone(),
            self.config.control_db.clone(),
            lock_name,
            run_id,
        );

        if !is_dry_run {
            sync_lock.acquire(15).await?;
        }

        // 2. Registrar inicio de ejecución en tabla de auditoría crm_sync_runs
        if !is_dry_run {
            AuditLogger::start_run(
                &self.target_pool,
                &self.config.control_db,
                run_id,
                "bootstrap",
                is_dry_run,
            )
            .await?;
        }

        let mut committed = false;

        // Ejecutar el pipeline de bootstrap capturando posibles fallos para rollback limpio
        match self
            .execute_pipeline(
                &mut sync_lock,
                run_id,
                batch_size,
                is_dry_run,
                &mut committed,
            )
            .await
        {
            Ok(summary) => {
                let duration_ms = start_time.elapsed().as_millis();
                let mut final_summary = summary;
                final_summary.duration_ms = duration_ms;

                if !is_dry_run {
                    AuditLogger::finish_run(
                        &self.target_pool,
                        &self.config.control_db,
                        run_id,
                        "success",
                        final_summary.total_rows as u32,
                        final_summary.total_rows as u32,
                        0,
                        0,
                        0,
                        None,
                        Some(serde_json::json!({
                            "epoch": final_summary.epoch,
                            "users": final_summary.users_count,
                            "clientes_cuentas": final_summary.clientes_cuentas_count,
                            "asignar_clientes": final_summary.asignar_clientes_count,
                            "duration_ms": duration_ms,
                            "target_schema": self.config.target_schema,
                            "dry_run": is_dry_run,
                        })),
                    )
                    .await?;

                    sync_lock.release().await?;
                }

                tracing::info!(
                    run_id = %run_id,
                    epoch = %final_summary.epoch,
                    total_rows = final_summary.total_rows,
                    duration_ms = duration_ms,
                    "Bootstrap de baseline completado con éxito"
                );

                Ok(final_summary)
            }
            Err(e) => {
                let duration_ms = start_time.elapsed().as_millis();
                if committed {
                    tracing::error!(
                        run_id = %run_id,
                        error = %e,
                        duration_ms = duration_ms,
                        "El nuevo baseline fue confirmado en destino, pero ocurrió un error en la limpieza o verificación posterior."
                    );
                } else {
                    tracing::error!(
                        run_id = %run_id,
                        error = %e,
                        duration_ms = duration_ms,
                        "Fallo antes de la confirmación del baseline. El baseline anterior se mantiene intacto."
                    );
                }

                if !is_dry_run {
                    let _ = AuditLogger::finish_run(
                        &self.target_pool,
                        &self.config.control_db,
                        run_id,
                        "failed",
                        0,
                        0,
                        0,
                        0,
                        0,
                        Some(&e.to_string()),
                        Some(serde_json::json!({
                            "duration_ms": duration_ms,
                            "target_schema": self.config.target_schema,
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

    async fn execute_pipeline(
        &self,
        sync_lock: &mut DistributedSyncLock,
        run_id: Uuid,
        batch_size: usize,
        is_dry_run: bool,
        committed: &mut bool,
    ) -> Result<BootstrapSummary> {
        // 3. Abrir un snapshot consistente único en origen (MariaDB)
        let mut source_conn =
            self.source_pool
                .acquire()
                .await
                .map_err(|e| DatabaseError::ConnectionFailed {
                    target: "MariaDB origen para bootstrap".into(),
                    source: e,
                })?;

        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *source_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "SET REPEATABLE READ en origen".into(),
                source: e,
            })?;

        sqlx::query("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            .execute(&mut *source_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "START TRANSACTION WITH CONSISTENT SNAPSHOT en origen".into(),
                source: e,
            })?;

        // 4. Leer epoch y capture_active en el mismo snapshot
        let state_row =
            sqlx::query("SELECT epoch, capture_active FROM crm_sync_state WHERE id = 1")
                .fetch_one(&mut *source_conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: "SELECT crm_sync_state en origen".into(),
                    source: e,
                })?;

        let epoch = DatabaseService::decode_str_or_bytes(&state_row, "epoch");
        let capture_active: u8 =
            state_row
                .try_get("capture_active")
                .map_err(|e| DatabaseError::QueryFailed {
                    target: "Mapeo de capture_active en crm_sync_state".into(),
                    source: e,
                })?;

        if capture_active != 1 {
            let _ = sqlx::query("ROLLBACK").execute(&mut *source_conn).await;
            return Err(CdcError::CaptureInactive.into());
        }

        tracing::info!(
            epoch = %epoch,
            capture_active = capture_active,
            "Snapshot consistente de origen inicializado con éxito"
        );

        if is_dry_run {
            // Modo simulación: estrictamente de solo lectura.
            // No crea, trunca ni modifica ninguna tabla en el destino MySQL.
            self.execute_dry_run_pipeline(&mut source_conn, epoch, run_id, batch_size)
                .await
        } else {
            // Modo aplicación: requiere lock exclusivo y utiliza staging aislado por run_id
            self.execute_apply_pipeline(
                &mut source_conn,
                sync_lock,
                epoch,
                run_id,
                batch_size,
                committed,
            )
            .await
        }
    }

    async fn execute_dry_run_pipeline(
        &self,
        source_conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        epoch: String,
        run_id: Uuid,
        batch_size: usize,
    ) -> Result<BootstrapSummary> {
        let (users_count, users_hash, user_ids) = self
            .stream_and_collect_ids(source_conn, CrmTable::Users, batch_size)
            .await?;

        let (cc_count, cc_hash, cc_ids) = self
            .stream_and_collect_ids(source_conn, CrmTable::ClientesCuentas, batch_size)
            .await?;

        let (ac_count, ac_hash) = self
            .stream_and_validate_fks(
                source_conn,
                CrmTable::AsignarClientes,
                batch_size,
                &user_ids,
                &cc_ids,
            )
            .await?;

        // Liberar transacción consistente en origen
        let _ = sqlx::query("COMMIT").execute(&mut **source_conn).await;

        // Revalidar época en origen
        let current_state = MariaDbDirtyTableReader::new(self.source_pool.clone())
            .get_state()
            .await?;
        if current_state.epoch != epoch {
            return Err(CdcError::EpochMismatch {
                source_epoch: current_state.epoch,
                local_epoch: epoch,
            }
            .into());
        }
        if !current_state.capture_active {
            return Err(CdcError::CaptureInactive.into());
        }

        tracing::info!(
            users = users_count,
            users_hash = %users_hash,
            clientes_cuentas = cc_count,
            cc_hash = %cc_hash,
            asignar_clientes = ac_count,
            ac_hash = %ac_hash,
            "Simulación (dry-run) de bootstrap completada con éxito: validación de lectura, hashes e integridad referencial aprobada sin modificar destino"
        );

        Ok(BootstrapSummary {
            run_id,
            epoch,
            users_count,
            clientes_cuentas_count: cc_count,
            asignar_clientes_count: ac_count,
            total_rows: users_count + cc_count + ac_count,
            duration_ms: 0,
            dry_run: true,
            ..Default::default()
        })
    }

    async fn execute_apply_pipeline(
        &self,
        source_conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        sync_lock: &mut DistributedSyncLock,
        epoch: String,
        run_id: Uuid,
        batch_size: usize,
        committed: &mut bool,
    ) -> Result<BootstrapSummary> {
        let suffix = &run_id.simple().to_string()[..8];
        let stage_users = format!("_stage_users_{}", suffix);
        let stage_cc = format!("_stage_cc_{}", suffix);
        let stage_ac = format!("_stage_ac_{}", suffix);

        self.prepare_staging_table(CrmTable::Users, &stage_users)
            .await?;
        self.prepare_staging_table(CrmTable::ClientesCuentas, &stage_cc)
            .await?;
        self.prepare_staging_table(CrmTable::AsignarClientes, &stage_ac)
            .await?;

        sync_lock.verify_connection().await?;

        let (users_count, users_hash) = self
            .stream_and_stage_table(source_conn, CrmTable::Users, &stage_users, batch_size)
            .await?;

        sync_lock.verify_connection().await?;

        let (cc_count, cc_hash) = self
            .stream_and_stage_table(
                source_conn,
                CrmTable::ClientesCuentas,
                &stage_cc,
                batch_size,
            )
            .await?;

        sync_lock.verify_connection().await?;

        let (ac_count, ac_hash) = self
            .stream_and_stage_table(
                source_conn,
                CrmTable::AsignarClientes,
                &stage_ac,
                batch_size,
            )
            .await?;

        // Liberar transacción consistente en origen tras lectura completa
        let _ = sqlx::query("COMMIT").execute(&mut **source_conn).await;

        tracing::info!(
            users = users_count,
            clientes_cuentas = cc_count,
            asignar_clientes = ac_count,
            "Carga a generación de staging completada. Iniciando validación..."
        );

        // Validar conteos, hashes, integridad referencial y ausencia de registros sobrantes en staging
        self.validate_staging_table(CrmTable::Users, &stage_users, users_count, &users_hash)
            .await?;
        self.validate_staging_table(CrmTable::ClientesCuentas, &stage_cc, cc_count, &cc_hash)
            .await?;
        self.validate_staging_table(CrmTable::AsignarClientes, &stage_ac, ac_count, &ac_hash)
            .await?;
        self.validate_referential_integrity(&stage_users, &stage_cc, &stage_ac)
            .await?;

        // Revalidar época en origen
        let current_state = MariaDbDirtyTableReader::new(self.source_pool.clone())
            .get_state()
            .await?;
        if current_state.epoch != epoch {
            return Err(CdcError::EpochMismatch {
                source_epoch: current_state.epoch,
                local_epoch: epoch,
            }
            .into());
        }
        if !current_state.capture_active {
            return Err(CdcError::CaptureInactive.into());
        }

        sync_lock.verify_connection().await?;

        // Publicar baseline y su epoch de forma atómica y conjunta dentro de la misma transacción
        self.publish_baseline_atomic(&stage_users, &stage_cc, &stage_ac, &epoch, run_id)
            .await?;
        *committed = true;

        // Limpieza de tablas de staging
        self.cleanup_staging(&stage_users, &stage_cc, &stage_ac)
            .await?;

        Ok(BootstrapSummary {
            run_id,
            epoch,
            users_count,
            clientes_cuentas_count: cc_count,
            asignar_clientes_count: ac_count,
            total_rows: users_count + cc_count + ac_count,
            duration_ms: 0,
            dry_run: false,
            ..Default::default()
        })
    }

    async fn prepare_staging_table(&self, table: CrmTable, stage_name: &str) -> Result<()> {
        let ddl_create = format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` LIKE `{}`.`{}`",
            self.config.target_schema,
            stage_name,
            self.config.target_schema,
            table.table_name()
        );
        sqlx::query(&ddl_create)
            .execute(&self.target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.{}", self.config.target_schema, stage_name),
                source: e,
            })?;

        let ddl_truncate = format!(
            "TRUNCATE TABLE `{}`.`{}`",
            self.config.target_schema, stage_name
        );
        sqlx::query(&ddl_truncate)
            .execute(&self.target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.{}", self.config.target_schema, stage_name),
                source: e,
            })?;

        Ok(())
    }

    async fn stream_and_stage_table(
        &self,
        source_conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        table: CrmTable,
        stage_name: &str,
        batch_size: usize,
    ) -> Result<(usize, String)> {
        let cols = table.pilot_columns();
        let col_names = cols
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");
        let pk = table.primary_key();

        let mut last_id: u64 = 0;
        let mut total_rows = 0;
        let mut hasher = Sha256::new();

        loop {
            let select_sql = format!(
                "SELECT {} FROM `{}` WHERE `{}` > ? ORDER BY `{}` ASC LIMIT ?",
                col_names,
                table.table_name(),
                pk,
                pk
            );

            let rows = sqlx::query(&select_sql)
                .bind(last_id)
                .bind(batch_size as u32)
                .fetch_all(&mut **source_conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("Origen {}", table.table_name()),
                    source: e,
                })?;

            if rows.is_empty() {
                break;
            }

            let count_chunk = rows.len();
            total_rows += count_chunk;

            let db_rows: Vec<DatabaseRow> = rows
                .iter()
                .map(|r| DatabaseService::row_to_database_row(r, cols))
                .collect();

            if let Some(last) = db_rows.last() {
                if let Some(id) = last.get("id").and_then(|v| v.as_u64()) {
                    last_id = id;
                }
            }

            // Actualizar hash canónico de origen
            for row in &db_rows {
                for col in cols {
                    if let Some(val) = row.get(col) {
                        hasher.update(col.as_bytes());
                        hasher.update(b"=");
                        hasher.update(val.to_canonical_string().as_bytes());
                        hasher.update(b";");
                    }
                }
            }

            // Insertar bloque en tabla de staging de destino
            self.insert_rows_into_staging(stage_name, cols, &db_rows)
                .await?;
        }

        let hash_hex = format!("{:x}", hasher.finalize());
        Ok((total_rows, hash_hex))
    }

    async fn insert_rows_into_staging(
        &self,
        stage_name: &str,
        cols: &[&str],
        db_rows: &[DatabaseRow],
    ) -> Result<()> {
        if db_rows.is_empty() {
            return Ok(());
        }

        let col_names = cols
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");
        let placeholders = vec!["?"; cols.len()].join(", ");
        let insert_sql = format!(
            "INSERT INTO `{}`.`{}` ({}) VALUES ({})",
            self.config.target_schema, stage_name, col_names, placeholders
        );

        let mut tx =
            self.target_pool
                .begin()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{}.{}", self.config.target_schema, stage_name),
                    source: e,
                })?;

        for row in db_rows {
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
                    target: format!("INSERT {}.{}", self.config.target_schema, stage_name),
                    source: e,
                })?;
        }

        tx.commit()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: format!("{}.{}", self.config.target_schema, stage_name),
                source: e,
            })?;

        Ok(())
    }

    async fn validate_staging_table(
        &self,
        table: CrmTable,
        stage_name: &str,
        expected_count: usize,
        expected_hash: &str,
    ) -> Result<()> {
        let count_sql = format!(
            "SELECT COUNT(*) AS cnt FROM `{}`.`{}`",
            self.config.target_schema, stage_name
        );
        let row = sqlx::query(&count_sql)
            .fetch_one(&self.target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.{}", self.config.target_schema, stage_name),
                source: e,
            })?;

        let staged_count: i64 = row.try_get("cnt").unwrap_or(0);
        if staged_count as usize != expected_count {
            let err_msg = format!(
                "Discrepancia de conteo en staging para {}: esperado {}, en staging {}",
                table.table_name(),
                expected_count,
                staged_count
            );
            return Err(SyncError::IntegrityValidationFailed(err_msg).into());
        }

        // Calcular hash en staging ordenado por PK para validar paridad de contenido
        let cols = table.pilot_columns();
        let col_names = cols
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");
        let select_all_sql = format!(
            "SELECT {} FROM `{}`.`{}` ORDER BY `{}` ASC",
            col_names,
            self.config.target_schema,
            stage_name,
            table.primary_key()
        );

        let rows = sqlx::query(&select_all_sql)
            .fetch_all(&self.target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.{}", self.config.target_schema, stage_name),
                source: e,
            })?;

        let mut hasher = Sha256::new();
        for r in &rows {
            let db_row = DatabaseService::row_to_database_row(r, cols);
            for col in cols {
                if let Some(val) = db_row.get(col) {
                    hasher.update(col.as_bytes());
                    hasher.update(b"=");
                    hasher.update(val.to_canonical_string().as_bytes());
                    hasher.update(b";");
                }
            }
        }

        let staged_hash = format!("{:x}", hasher.finalize());
        if staged_hash != expected_hash {
            let err_msg = format!(
                "Discrepancia de hash en staging para {}: esperado {}, calculado {}",
                table.table_name(),
                expected_hash,
                staged_hash
            );
            return Err(SyncError::IntegrityValidationFailed(err_msg).into());
        }

        tracing::info!(
            table = table.table_name(),
            count = staged_count,
            hash = %staged_hash,
            "Validación de paridad y contenido en staging exitosa"
        );

        Ok(())
    }

    async fn validate_referential_integrity(
        &self,
        stage_users: &str,
        stage_cc: &str,
        stage_ac: &str,
    ) -> Result<()> {
        let orphan_checks_sql = format!(
            "SELECT \
             (SELECT COUNT(*) FROM `{schema}`.`{stage_ac}` \
              WHERE cliente_cuenta_id IS NOT NULL \
                AND cliente_cuenta_id NOT IN (SELECT id FROM `{schema}`.`{stage_cc}`)) AS orphan_cuenta, \
             (SELECT COUNT(*) FROM `{schema}`.`{stage_ac}` \
              WHERE solicitante_user_id IS NOT NULL \
                AND solicitante_user_id NOT IN (SELECT id FROM `{schema}`.`{stage_users}`)) AS orphan_solicitante, \
             (SELECT COUNT(*) FROM `{schema}`.`{stage_ac}` \
              WHERE asesor_destino_user_id IS NOT NULL \
                AND asesor_destino_user_id NOT IN (SELECT id FROM `{schema}`.`{stage_users}`)) AS orphan_asesor, \
             (SELECT COUNT(*) FROM `{schema}`.`{stage_ac}` \
              WHERE aprobado_por_user_id IS NOT NULL \
                AND aprobado_por_user_id NOT IN (SELECT id FROM `{schema}`.`{stage_users}`)) AS orphan_aprobador",
            schema = self.config.target_schema,
            stage_ac = stage_ac,
            stage_cc = stage_cc,
            stage_users = stage_users
        );

        let row = sqlx::query(&orphan_checks_sql)
            .fetch_one(&self.target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "Validación integridad referencial staging".into(),
                source: e,
            })?;

        let orphan_cuenta: i64 = row.try_get("orphan_cuenta").unwrap_or(0);
        let orphan_solicitante: i64 = row.try_get("orphan_solicitante").unwrap_or(0);
        let orphan_asesor: i64 = row.try_get("orphan_asesor").unwrap_or(0);
        let orphan_aprobador: i64 = row.try_get("orphan_aprobador").unwrap_or(0);

        if orphan_cuenta > 0 || orphan_solicitante > 0 || orphan_asesor > 0 || orphan_aprobador > 0
        {
            let err_msg = format!(
                "Fallo de integridad referencial en las 4 FKs de asignar_clientes: \
                 {} cuentas huérfanas, {} solicitantes huérfanos, {} asesores huérfanos, {} aprobadores huérfanos",
                orphan_cuenta, orphan_solicitante, orphan_asesor, orphan_aprobador
            );
            tracing::error!(err_msg);
            return Err(SyncError::IntegrityValidationFailed(err_msg).into());
        }

        tracing::info!("Validación de integridad referencial de las 4 FKs aprobada sin orfandades");
        Ok(())
    }

    async fn stream_and_collect_ids(
        &self,
        source_conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        table: CrmTable,
        batch_size: usize,
    ) -> Result<(usize, String, std::collections::HashSet<u64>)> {
        let cols = table.pilot_columns();
        let col_names = cols
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");
        let pk = table.primary_key();

        let mut last_id: u64 = 0;
        let mut total_rows = 0;
        let mut hasher = Sha256::new();
        let mut ids = std::collections::HashSet::new();

        loop {
            let select_sql = format!(
                "SELECT {} FROM `{}` WHERE `{}` > ? ORDER BY `{}` ASC LIMIT ?",
                col_names,
                table.table_name(),
                pk,
                pk
            );

            let rows = sqlx::query(&select_sql)
                .bind(last_id)
                .bind(batch_size as u32)
                .fetch_all(&mut **source_conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("Origen {}", table.table_name()),
                    source: e,
                })?;

            if rows.is_empty() {
                break;
            }

            let count_chunk = rows.len();
            total_rows += count_chunk;

            let db_rows: Vec<DatabaseRow> = rows
                .iter()
                .map(|r| DatabaseService::row_to_database_row(r, cols))
                .collect();

            for row in &db_rows {
                if let Some(id) = row.get("id").and_then(|v| v.as_u64()) {
                    ids.insert(id);
                    last_id = id;
                }

                for col in cols {
                    if let Some(val) = row.get(col) {
                        hasher.update(col.as_bytes());
                        hasher.update(b"=");
                        hasher.update(val.to_canonical_string().as_bytes());
                        hasher.update(b";");
                    }
                }
            }
        }

        let hash_hex = format!("{:x}", hasher.finalize());
        Ok((total_rows, hash_hex, ids))
    }

    async fn stream_and_validate_fks(
        &self,
        source_conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
        table: CrmTable,
        batch_size: usize,
        user_ids: &std::collections::HashSet<u64>,
        cc_ids: &std::collections::HashSet<u64>,
    ) -> Result<(usize, String)> {
        let cols = table.pilot_columns();
        let col_names = cols
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");
        let pk = table.primary_key();

        let mut last_id: u64 = 0;
        let mut total_rows = 0;
        let mut hasher = Sha256::new();

        loop {
            let select_sql = format!(
                "SELECT {} FROM `{}` WHERE `{}` > ? ORDER BY `{}` ASC LIMIT ?",
                col_names,
                table.table_name(),
                pk,
                pk
            );

            let rows = sqlx::query(&select_sql)
                .bind(last_id)
                .bind(batch_size as u32)
                .fetch_all(&mut **source_conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("Origen {}", table.table_name()),
                    source: e,
                })?;

            if rows.is_empty() {
                break;
            }

            let count_chunk = rows.len();
            total_rows += count_chunk;

            let db_rows: Vec<DatabaseRow> = rows
                .iter()
                .map(|r| DatabaseService::row_to_database_row(r, cols))
                .collect();

            for row in &db_rows {
                if let Some(id) = row.get("id").and_then(|v| v.as_u64()) {
                    last_id = id;
                }

                // Validar integridad referencial en memoria para las 4 FKs de asignar_clientes
                if let Some(cc_id) = row.get("cliente_cuenta_id").and_then(|v| v.as_u64()) {
                    if !cc_ids.contains(&cc_id) {
                        return Err(SyncError::IntegrityValidationFailed(format!(
                            "Validación de FK en dry-run fallida: cliente_cuenta_id {} huérfano",
                            cc_id
                        ))
                        .into());
                    }
                }
                for fk_col in [
                    "solicitante_user_id",
                    "asesor_destino_user_id",
                    "aprobado_por_user_id",
                ] {
                    if let Some(u_id) = row.get(fk_col).and_then(|v| v.as_u64()) {
                        if !user_ids.contains(&u_id) {
                            return Err(SyncError::IntegrityValidationFailed(format!(
                                "Validación de FK en dry-run fallida: {} {} huérfano",
                                fk_col, u_id
                            ))
                            .into());
                        }
                    }
                }

                for col in cols {
                    if let Some(val) = row.get(col) {
                        hasher.update(col.as_bytes());
                        hasher.update(b"=");
                        hasher.update(val.to_canonical_string().as_bytes());
                        hasher.update(b";");
                    }
                }
            }
        }

        let hash_hex = format!("{:x}", hasher.finalize());
        Ok((total_rows, hash_hex))
    }

    async fn publish_baseline_atomic(
        &self,
        stage_users: &str,
        stage_cc: &str,
        stage_ac: &str,
        epoch: &str,
        run_id: Uuid,
    ) -> Result<()> {
        let mut tx =
            self.target_pool
                .begin()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Destino TX publish baseline".into(),
                    source: e,
                })?;

        // 1. Eliminar datos existentes en orden de dependencia inverso
        let tables_order = [
            CrmTable::AsignarClientes,
            CrmTable::ClientesCuentas,
            CrmTable::Users,
        ];
        for table in tables_order {
            let delete_sql = format!(
                "DELETE FROM `{}`.`{}`",
                self.config.target_schema,
                table.table_name()
            );
            sqlx::query(&delete_sql)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{}.{}", self.config.target_schema, table.table_name()),
                    source: e,
                })?;
        }

        // 2. Insertar desde staging en orden directo de dependencias
        let stage_pairs = [
            (CrmTable::Users, stage_users),
            (CrmTable::ClientesCuentas, stage_cc),
            (CrmTable::AsignarClientes, stage_ac),
        ];

        for (table, stage_name) in stage_pairs {
            let cols = table.pilot_columns();
            let col_names = cols
                .iter()
                .map(|c| format!("`{}`", c))
                .collect::<Vec<_>>()
                .join(", ");

            let insert_sql = format!(
                "INSERT INTO `{}`.`{}` ({}) SELECT {} FROM `{}`.`{}`",
                self.config.target_schema,
                table.table_name(),
                col_names,
                col_names,
                self.config.target_schema,
                stage_name
            );

            sqlx::query(&insert_sql)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("Publicar {} -> {}", stage_name, table.table_name()),
                    source: e,
                })?;
        }

        // 3. Registrar epoch validado persistentemente en crm_sync_state_local DENTRO de la misma transacción
        AuditLogger::set_local_epoch_tx(
            &mut tx,
            &self.config.control_db,
            epoch,
            Some(&run_id.to_string()),
            Some("Baseline inicial publicado mediante bootstrap"),
        )
        .await?;

        // 4. Confirmar transacción conjuntamente (datos y estado)
        tx.commit()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "Commit publish baseline y epoch local".into(),
                source: e,
            })?;

        tracing::info!(
            epoch = %epoch,
            "Publicación atómica conjunta de baseline y época local completada con éxito"
        );

        Ok(())
    }

    async fn cleanup_staging(
        &self,
        stage_users: &str,
        stage_cc: &str,
        stage_ac: &str,
    ) -> Result<()> {
        for stage in [stage_users, stage_cc, stage_ac] {
            let drop_sql = format!(
                "DROP TABLE IF EXISTS `{}`.`{}`",
                self.config.target_schema, stage
            );
            let _ = sqlx::query(&drop_sql).execute(&self.target_pool).await;
        }
        Ok(())
    }

    // =========================================================================
    // BOOTSTRAP CDC-16 V3 (16 tablas, 194 columnas exactas, digests deterministas)
    // =========================================================================

    pub async fn run_bootstrap_v3(
        &self,
        batch_size: usize,
        is_dry_run: bool,
    ) -> Result<BootstrapSummary> {
        let run_id = Uuid::new_v4();
        let start_time = Instant::now();
        let manifest = ManifestV3::get();

        // Fail-closed: verificar esquema de destino de las 16 tablas antes de iniciar
        DatabaseService::verify_replica_v3_schema(&self.target_pool, &self.config.target_schema)
            .await?;

        let lock_name = DistributedSyncLock::generate_lock_name(
            &self.config.source_db_name,
            &self.config.target_schema,
        );
        let mut sync_lock = DistributedSyncLock::new(
            self.target_pool.clone(),
            self.config.control_db.clone(),
            lock_name,
            run_id,
        );
        if !is_dry_run {
            sync_lock.acquire(15).await?;
            AuditLogger::start_run(
                &self.target_pool,
                &self.config.control_db,
                run_id,
                "bootstrap",
                is_dry_run,
            )
            .await?;
        }

        let mut committed = false;
        let outcome = self
            .execute_v3_pipeline(
                &mut sync_lock,
                run_id,
                batch_size.clamp(1, 2000),
                is_dry_run,
                &mut committed,
                manifest,
            )
            .await;

        let duration_ms = start_time.elapsed().as_millis();
        match outcome {
            Ok(mut summary) => {
                summary.duration_ms = duration_ms;
                if !is_dry_run {
                    AuditLogger::finish_run(
                        &self.target_pool,
                        &self.config.control_db,
                        run_id,
                        "success",
                        summary.total_rows as u32,
                        summary.total_rows as u32,
                        0,
                        0,
                        0,
                        None,
                        Some(serde_json::json!({
                            "epoch": summary.epoch,
                            "manifest_sha256": summary.manifest_sha256,
                            "table_counts": summary.table_counts,
                            "table_hashes": summary.table_hashes,
                            "monetary_totals": summary.monetary_totals,
                            "duration_ms": duration_ms,
                            "target_schema": self.config.target_schema,
                            "dry_run": is_dry_run,
                        })),
                    )
                    .await?;
                    sync_lock.release().await?;
                }
                Ok(summary)
            }
            Err(e) => {
                if !is_dry_run {
                    let _ = AuditLogger::finish_run(
                        &self.target_pool,
                        &self.config.control_db,
                        run_id,
                        "failed",
                        0,
                        0,
                        0,
                        0,
                        0,
                        Some(&e.to_string()),
                        Some(serde_json::json!({
                            "duration_ms": duration_ms,
                            "target_schema": self.config.target_schema,
                            "committed": committed,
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

    async fn execute_v3_pipeline(
        &self,
        sync_lock: &mut DistributedSyncLock,
        run_id: Uuid,
        batch_size: usize,
        is_dry_run: bool,
        committed: &mut bool,
        manifest: &ManifestV3,
    ) -> Result<BootstrapSummary> {
        let mut source_conn =
            self.source_pool
                .acquire()
                .await
                .map_err(|e| DatabaseError::ConnectionFailed {
                    target: "MariaDB origen para bootstrap v3".into(),
                    source: e,
                })?;

        sqlx::query("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
            .execute(&mut *source_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "SET NAMES bootstrap v3".into(),
                source: e,
            })?;
        sqlx::query("SET SESSION time_zone = '+00:00'")
            .execute(&mut *source_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "SET time_zone bootstrap v3".into(),
                source: e,
            })?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *source_conn)
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "SET REPEATABLE READ bootstrap v3".into(),
                source: e,
            })?;

        let mut snapshot_tx = sqlx::Connection::begin_with(
            &mut *source_conn,
            "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
        )
        .await
        .map_err(|e| DatabaseError::TransactionError {
            target: "Consistent snapshot bootstrap v3".into(),
            source: e,
        })?;

        let state_row = sqlx::query(
            "SELECT epoch, capture_active, manifest_sha256 FROM crm_sync_state_v3 WHERE id = 1",
        )
        .fetch_optional(&mut *snapshot_tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: "crm_sync_state_v3 bootstrap".into(),
            source: e,
        })?
        .ok_or(CdcError::StateMissing)?;

        let epoch = DatabaseService::decode_str_or_bytes(&state_row, "epoch");
        let capture_active: u8 = state_row.try_get("capture_active").unwrap_or(0);
        let manifest_sha256 = DatabaseService::decode_str_or_bytes(&state_row, "manifest_sha256");

        if capture_active != 1 {
            return Err(CdcError::CaptureInactive.into());
        }
        if manifest_sha256 != manifest.sha256 {
            return Err(SyncError::IntegrityValidationFailed(format!(
                "Deriva manifest_sha256 en origen: esperado {}, obtenido {}",
                manifest.sha256, manifest_sha256
            ))
            .into());
        }

        let mut table_counts = BTreeMap::new();
        let mut table_hashes = BTreeMap::new();
        let mut monetary = MonetaryAccumulator::default();
        let mut total_rows = 0usize;

        if is_dry_run {
            let parent_tables: HashSet<CrmTable> = [
                CrmTable::Users,
                CrmTable::ClientesCuentas,
                CrmTable::CcdArchivos,
                CrmTable::CcdClientes,
                CrmTable::PagosLotes,
                CrmTable::PromesasPago,
            ]
            .into_iter()
            .collect();
            let mut known_parent_ids: HashMap<String, HashSet<u64>> = HashMap::new();

            for &table in &manifest.ordered_tables {
                let mut parent_ids = HashSet::new();
                let mut acc = TableDigestAccumulator::new();
                let mut last_key: Option<CdcKey> = None;

                loop {
                    let chunk =
                        fetch_v3_table_chunk(&mut snapshot_tx, None, table, &last_key, batch_size)
                            .await?;
                    if chunk.is_empty() {
                        break;
                    }
                    for r in &chunk {
                        let key = r.get_cdc_key(table)?;
                        let digest = compute_spec_row_digest(table, r)?;
                        acc.push_row_digest(&digest);
                        monetary.observe_row(table, r);

                        if parent_tables.contains(&table) {
                            if let Some(id) = key.as_u64() {
                                parent_ids.insert(id);
                            }
                        }
                        for rel in manifest.outgoing(table) {
                            if let Some(fk) = r.get(&rel.column).and_then(|v| v.as_u64()) {
                                let set = known_parent_ids.get(&rel.parent).ok_or_else(|| {
                                    SyncError::IntegrityValidationFailed(format!(
                                        "Orden topológico inválido en dry-run: padre {}",
                                        rel.parent
                                    ))
                                })?;
                                if !set.contains(&fk) {
                                    return Err(SyncError::IntegrityValidationFailed(format!(
                                        "FK huérfana en dry-run {}.{}: {} -> {}.{}",
                                        rel.child, rel.column, fk, rel.parent, rel.parent_column
                                    ))
                                    .into());
                                }
                            }
                        }
                        last_key = Some(key);
                    }
                }

                let (cnt, digest) = acc.finish_hex();
                if parent_tables.contains(&table) {
                    known_parent_ids.insert(table.table_name().to_string(), parent_ids);
                }
                table_counts.insert(table.table_name().to_string(), cnt);
                table_hashes.insert(table.table_name().to_string(), digest);
                total_rows += cnt;
            }

            snapshot_tx
                .commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Commit snapshot dry-run bootstrap v3".into(),
                    source: e,
                })?;

            let current_state = MariaDbCdcV3Reader::new(self.source_pool.clone())
                .get_state_v3()
                .await?;
            if current_state.epoch != epoch {
                return Err(CdcError::EpochMismatch {
                    source_epoch: current_state.epoch,
                    local_epoch: epoch,
                }
                .into());
            }
            if !current_state.capture_active {
                return Err(CdcError::CaptureInactive.into());
            }

            return Ok(BootstrapSummary {
                run_id,
                epoch,
                manifest_sha256,
                users_count: *table_counts.get("users").unwrap_or(&0),
                clientes_cuentas_count: *table_counts.get("clientes_cuentas").unwrap_or(&0),
                asignar_clientes_count: *table_counts.get("asignar_clientes").unwrap_or(&0),
                total_rows,
                duration_ms: 0,
                dry_run: true,
                table_counts,
                table_hashes,
                monetary_totals: monetary.to_json(),
            });
        }

        // Modo APPLY: staging aislado para las 16 tablas
        let suffix = &run_id.simple().to_string()[..8];
        let mut stage_names: Vec<(CrmTable, String)> =
            Vec::with_capacity(manifest.ordered_tables.len());
        for (idx, &table) in manifest.ordered_tables.iter().enumerate() {
            let stage = format!("_stage_v16_{idx:02}_{suffix}");
            self.prepare_staging_table(table, &stage).await?;
            stage_names.push((table, stage));
        }

        let apply_res: Result<BootstrapSummary> = async {
            for (table, stage) in &stage_names {
                sync_lock.verify_connection().await?;
                let cols = table.replicated_columns();
                let mut acc = TableDigestAccumulator::new();
                let mut last_key: Option<CdcKey> = None;

                loop {
                    let chunk =
                        fetch_v3_table_chunk(&mut snapshot_tx, None, *table, &last_key, batch_size)
                            .await?;
                    if chunk.is_empty() {
                        break;
                    }
                    for r in &chunk {
                        let key = r.get_cdc_key(*table)?;
                        let digest = compute_spec_row_digest(*table, r)?;
                        acc.push_row_digest(&digest);
                        monetary.observe_row(*table, r);
                        last_key = Some(key);
                    }
                    self.insert_rows_into_staging(stage, cols, &chunk).await?;
                }

                let (cnt, digest) = acc.finish_hex();
                table_counts.insert(table.table_name().to_string(), cnt);
                table_hashes.insert(table.table_name().to_string(), digest);
                total_rows += cnt;
            }

            snapshot_tx
                .commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Commit snapshot apply bootstrap v3".into(),
                    source: e,
                })?;

            // Validar conteos, hashes deterministas y montos en todas las 16 tablas de staging
            let mut staged_monetary = MonetaryAccumulator::default();
            for (table, stage) in &stage_names {
                let expected_cnt = *table_counts.get(table.table_name()).unwrap_or(&0);
                let expected_hash = table_hashes
                    .get(table.table_name())
                    .map(String::as_str)
                    .unwrap_or("");
                self.validate_staging_table_v3(
                    *table,
                    stage,
                    expected_cnt,
                    expected_hash,
                    batch_size,
                    &mut staged_monetary,
                )
                .await?;
            }
            if staged_monetary != monetary {
                return Err(SyncError::IntegrityValidationFailed(format!(
                    "Discrepancia monetaria en staging v3: origen={}, staging={}",
                    monetary.to_json(),
                    staged_monetary.to_json()
                ))
                .into());
            }

            self.validate_staging_integrity_16(&stage_names, manifest)
                .await?;

            let current_state = MariaDbCdcV3Reader::new(self.source_pool.clone())
                .get_state_v3()
                .await?;
            if current_state.epoch != epoch {
                return Err(CdcError::EpochMismatch {
                    source_epoch: current_state.epoch,
                    local_epoch: epoch,
                }
                .into());
            }
            if !current_state.capture_active {
                return Err(CdcError::CaptureInactive.into());
            }

            sync_lock.verify_connection().await?;

            let baseline_hashes_json = serde_json::json!({
                "counts": table_counts,
                "hashes": table_hashes,
                "monetary": monetary.to_json(),
            });
            self.publish_baseline_atomic_v3(
                &stage_names,
                &epoch,
                &manifest_sha256,
                run_id,
                &baseline_hashes_json,
            )
            .await?;
            *committed = true;

            Ok(BootstrapSummary {
                run_id,
                epoch,
                manifest_sha256,
                users_count: *table_counts.get("users").unwrap_or(&0),
                clientes_cuentas_count: *table_counts.get("clientes_cuentas").unwrap_or(&0),
                asignar_clientes_count: *table_counts.get("asignar_clientes").unwrap_or(&0),
                total_rows,
                duration_ms: 0,
                dry_run: false,
                table_counts,
                table_hashes,
                monetary_totals: monetary.to_json(),
            })
        }
        .await;

        // Limpiar staging siempre tras completar o fallar
        for (_, stage) in &stage_names {
            let drop_sql = format!(
                "DROP TABLE IF EXISTS `{}`.`{}`",
                self.config.target_schema, stage
            );
            let _ = sqlx::query(&drop_sql).execute(&self.target_pool).await;
        }

        apply_res
    }

    async fn validate_staging_table_v3(
        &self,
        table: CrmTable,
        stage_name: &str,
        expected_count: usize,
        expected_hash: &str,
        batch_size: usize,
        staged_monetary: &mut MonetaryAccumulator,
    ) -> Result<()> {
        let count_sql = format!(
            "SELECT COUNT(*) AS cnt FROM `{}`.`{}`",
            self.config.target_schema, stage_name
        );
        let staged_count: i64 = sqlx::query(&count_sql)
            .fetch_one(&self.target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.{}", self.config.target_schema, stage_name),
                source: e,
            })?
            .try_get("cnt")
            .unwrap_or(0);
        if staged_count as usize != expected_count {
            return Err(SyncError::IntegrityValidationFailed(format!(
                "Discrepancia de conteo en staging para {}: esperado {}, staging {}",
                table.table_name(),
                expected_count,
                staged_count
            ))
            .into());
        }

        let mut acc = TableDigestAccumulator::new();
        let mut last_key: Option<CdcKey> = None;
        loop {
            let mut conn =
                self.target_pool
                    .acquire()
                    .await
                    .map_err(|e| DatabaseError::ConnectionFailed {
                        target: "validate_staging_table_v3".into(),
                        source: e,
                    })?;
            let chunk = fetch_v3_table_chunk_raw(
                &mut conn,
                Some(&self.config.target_schema),
                stage_name,
                table,
                &last_key,
                batch_size,
            )
            .await?;
            if chunk.is_empty() {
                break;
            }
            for r in &chunk {
                let key = r.get_cdc_key(table)?;
                let digest = compute_spec_row_digest(table, r)?;
                acc.push_row_digest(&digest);
                staged_monetary.observe_row(table, r);
                last_key = Some(key);
            }
        }
        let (_, staged_hash) = acc.finish_hex();
        if staged_hash != expected_hash {
            return Err(SyncError::IntegrityValidationFailed(format!(
                "Discrepancia de hash determinista en staging para {}: esperado {}, staging {}",
                table.table_name(),
                expected_hash,
                staged_hash
            ))
            .into());
        }
        Ok(())
    }

    async fn validate_staging_integrity_16(
        &self,
        stage_names: &[(CrmTable, String)],
        manifest: &ManifestV3,
    ) -> Result<()> {
        let stage_map: HashMap<&str, &str> = stage_names
            .iter()
            .map(|(t, s)| (t.table_name(), s.as_str()))
            .collect();

        for rel in &manifest.raw.relationships {
            let child_stage = stage_map[rel.child.as_str()];
            let parent_stage = stage_map[rel.parent.as_str()];
            let sql = format!(
                "SELECT COUNT(*) AS cnt FROM `{s}`.`{child_stage}` c \
                 LEFT JOIN `{s}`.`{parent_stage}` p ON p.`{pcol}` = c.`{col}` \
                 WHERE c.`{col}` IS NOT NULL AND p.`{pcol}` IS NULL",
                s = self.config.target_schema,
                col = rel.column,
                pcol = rel.parent_column,
            );
            let cnt: i64 = sqlx::query(&sql)
                .fetch_one(&self.target_pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("staging FK {}", rel.name),
                    source: e,
                })?
                .try_get("cnt")
                .unwrap_or(0);
            if cnt > 0 {
                return Err(SyncError::IntegrityValidationFailed(format!(
                    "Staging {} ({}.{}) tiene {} referencias huérfanas hacia {}",
                    rel.name, rel.child, rel.column, cnt, rel.parent
                ))
                .into());
            }
        }
        Ok(())
    }

    async fn publish_baseline_atomic_v3(
        &self,
        stage_names: &[(CrmTable, String)],
        epoch: &str,
        manifest_sha256: &str,
        run_id: Uuid,
        baseline_hashes_json: &serde_json::Value,
    ) -> Result<()> {
        let mut tx =
            self.target_pool
                .begin()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: "Destino TX publish baseline v3".into(),
                    source: e,
                })?;

        // 1. Limpiar en orden topológico inverso (hijos antes que padres)
        for (table, _) in stage_names.iter().rev() {
            let del_sql = format!(
                "DELETE FROM `{}`.`{}`",
                self.config.target_schema,
                table.table_name()
            );
            sqlx::query(&del_sql).execute(&mut *tx).await.map_err(|e| {
                DatabaseError::QueryFailed {
                    target: format!(
                        "DELETE {}.{}",
                        self.config.target_schema,
                        table.table_name()
                    ),
                    source: e,
                }
            })?;
        }

        // 2. Publicar desde staging en orden topológico directo (padres antes que hijos)
        for (table, stage_name) in stage_names {
            let cols = table.replicated_columns();
            let col_names = cols
                .iter()
                .map(|c| format!("`{c}`"))
                .collect::<Vec<_>>()
                .join(", ");
            let insert_sql = format!(
                "INSERT INTO `{s}`.`{tbl}` ({col_names}) SELECT {col_names} FROM `{s}`.`{stage_name}`",
                s = self.config.target_schema,
                tbl = table.table_name(),
            );
            sqlx::query(&insert_sql)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("Publicar {} -> {}", stage_name, table.table_name()),
                    source: e,
                })?;
        }

        // 3. Registrar epoch + manifest_sha256 + baseline_hashes dentro de la MISMA transacción
        AuditLogger::set_local_baseline_tx_v3(
            &mut tx,
            &self.config.control_db,
            epoch,
            manifest_sha256,
            Some(&run_id.to_string()),
            Some(baseline_hashes_json),
            Some("Baseline CDC-16 v3 publicado mediante bootstrap"),
        )
        .await?;

        tx.commit()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: "Commit publish baseline v3 y epoch local".into(),
                source: e,
            })?;

        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct MonetaryAccumulator {
    clientes_deuda_capital: Decimal,
    clientes_interes: Decimal,
    clientes_deuda_total: Decimal,
    pagos_monto_pagado: Decimal,
    promesas_monto: Decimal,
    promesas_monto_convenio: Decimal,
    promesas_monto_cuota: Decimal,
    cuotas_monto: Decimal,
    cna_monto_pagado: Decimal,
}

impl MonetaryAccumulator {
    fn observe_row(&mut self, table: CrmTable, row: &DatabaseRow) {
        let add_dec = |acc: &mut Decimal, col: &str| {
            if let Some(RowValue::Decimal(d)) = row.get(col) {
                *acc += *d;
            }
        };
        match table {
            CrmTable::ClientesCuentas => {
                add_dec(&mut self.clientes_deuda_capital, "deuda_capital");
                add_dec(&mut self.clientes_interes, "interes");
                add_dec(&mut self.clientes_deuda_total, "deuda_total");
            }
            CrmTable::Pagos => add_dec(&mut self.pagos_monto_pagado, "monto_pagado"),
            CrmTable::PromesasPago => {
                add_dec(&mut self.promesas_monto, "monto");
                add_dec(&mut self.promesas_monto_convenio, "monto_convenio");
                add_dec(&mut self.promesas_monto_cuota, "monto_cuota");
            }
            CrmTable::PromesaCuotas => add_dec(&mut self.cuotas_monto, "monto"),
            CrmTable::CnaSolicitudes => add_dec(&mut self.cna_monto_pagado, "monto_pagado"),
            _ => {}
        }
    }

    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "clientes_cuentas_deuda_capital": self.clientes_deuda_capital.to_string(),
            "clientes_cuentas_interes": self.clientes_interes.to_string(),
            "clientes_cuentas_deuda_total": self.clientes_deuda_total.to_string(),
            "pagos_monto_pagado": self.pagos_monto_pagado.to_string(),
            "promesas_pago_monto": self.promesas_monto.to_string(),
            "promesas_pago_monto_convenio": self.promesas_monto_convenio.to_string(),
            "promesas_pago_monto_cuota": self.promesas_monto_cuota.to_string(),
            "promesa_cuotas_monto": self.cuotas_monto.to_string(),
            "cna_solicitudes_monto_pagado": self.cna_monto_pagado.to_string(),
        })
    }
}

pub async fn fetch_v3_table_chunk(
    conn: &mut sqlx::MySqlConnection,
    schema: Option<&str>,
    table: CrmTable,
    last_key: &Option<CdcKey>,
    limit: usize,
) -> Result<Vec<DatabaseRow>> {
    fetch_v3_table_chunk_raw(conn, schema, table.table_name(), table, last_key, limit).await
}

pub async fn fetch_v3_table_chunk_raw(
    conn: &mut sqlx::MySqlConnection,
    schema: Option<&str>,
    physical_table: &str,
    table: CrmTable,
    last_key: &Option<CdcKey>,
    limit: usize,
) -> Result<Vec<DatabaseRow>> {
    let cols = table.replicated_columns();
    let col_names = cols
        .iter()
        .map(|c| format!("`{c}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let table_spec = match schema {
        Some(s) => format!("`{s}`.`{physical_table}`"),
        None => format!("`{physical_table}`"),
    };

    let rows = match (table.key_kind(), last_key) {
        (CdcKeyKind::Uint, None) => {
            let sql = format!("SELECT {col_names} FROM {table_spec} ORDER BY id ASC LIMIT ?");
            sqlx::query(&sql)
                .bind(limit as u64)
                .fetch_all(conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: table_spec,
                    source: e,
                })?
        }
        (CdcKeyKind::Uint, Some(last)) => {
            let last_id = last.as_u64().ok_or_else(|| {
                SyncError::IntegrityValidationFailed("Cursor uint inválido en keyset".into())
            })?;
            let sql = format!(
                "SELECT {col_names} FROM {table_spec} WHERE id > ? ORDER BY id ASC LIMIT ?"
            );
            sqlx::query(&sql)
                .bind(last_id)
                .bind(limit as u64)
                .fetch_all(conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: table_spec,
                    source: e,
                })?
        }
        (CdcKeyKind::Text, None) => {
            let sql = format!(
                "SELECT {col_names} FROM {table_spec} ORDER BY id COLLATE utf8mb4_bin ASC LIMIT ?"
            );
            sqlx::query(&sql)
                .bind(limit as u64)
                .fetch_all(conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: table_spec,
                    source: e,
                })?
        }
        (CdcKeyKind::Text, Some(last)) => {
            let sql = format!(
                "SELECT {col_names} FROM {table_spec} WHERE id COLLATE utf8mb4_bin > ? ORDER BY id COLLATE utf8mb4_bin ASC LIMIT ?"
            );
            sqlx::query(&sql)
                .bind(last.as_str())
                .bind(limit as u64)
                .fetch_all(conn)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: table_spec,
                    source: e,
                })?
        }
    };

    Ok(rows
        .iter()
        .map(|r| DatabaseService::row_to_database_row(r, cols))
        .collect())
}
