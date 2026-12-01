use crate::audit::logger::{AckResolution, AuditLogger};
use crate::cdc::consumer::{MariaDbCdcV3Reader, MariaDbDirtyTableReader};
use crate::cdc::contract::{CdcRecord, CdcSourceReader, CdcV3Record};
use crate::config::{AppConfig, CdcProtocol};
use crate::database::DatabaseService;
use crate::domain::table::CrmTable;
use crate::error::{CdcError, Result, SyncError};
use crate::reports::ReportExecutor;
use crate::sync::batch::BatchProcessor;
use crate::sync::lock::DistributedSyncLock;
use sqlx::MySqlPool;
use std::time::Instant;
use uuid::Uuid;

pub struct SyncEngine {
    source_pool: MySqlPool,
    target_pool: MySqlPool,
    config: AppConfig,
}

#[derive(Debug, Default)]
pub struct SyncEngineSummary {
    pub run_id: Uuid,
    pub total_leidos: usize,
    pub inserts: usize,
    pub updates: usize,
    pub deletes: usize,
    pub no_ops: usize,
    pub duracion_ms: u128,
    pub reportes_procesados: usize,
    pub stages: crate::metrics::collector::StageMetrics,
}

impl SyncEngine {
    pub fn new(source_pool: MySqlPool, target_pool: MySqlPool, config: AppConfig) -> Self {
        Self {
            source_pool,
            target_pool,
            config,
        }
    }

    pub async fn run_incremental_sync(
        &self,
        tables: &[CrmTable],
        batch_size: usize,
        max_budget_secs: u64,
        run_reports: bool,
        is_dry_run: bool,
    ) -> Result<SyncEngineSummary> {
        let metrics = crate::metrics::collector::new_stage_metrics();
        let result = crate::metrics::collector::STAGES
            .scope(
                metrics.clone(),
                self.run_measured(
                    tables,
                    batch_size.clamp(1, 500),
                    max_budget_secs,
                    run_reports,
                    is_dry_run,
                ),
            )
            .await;
        let stages = metrics.lock().expect("metrics lock").clone();
        tracing::info!(stages = %serde_json::json!(stages), success = result.is_ok(), "CDC stage metrics");
        result.map(|mut summary| {
            summary.stages = stages;
            summary
        })
    }

    async fn resolve_ack_batches(
        &self,
        reader: &MariaDbDirtyTableReader,
        lock: &mut DistributedSyncLock,
        epoch: &str,
        records: &[CdcRecord],
    ) -> Result<()> {
        for chunk in records.chunks(crate::cdc::ack_batch::ACK_BATCH_LIMIT) {
            lock.verify_connection().await?;
            let resolutions = match reader.acknowledge_batch(epoch, chunk).await {
                Ok(r) => r,
                Err(original) => {
                    // A failed CALL may have committed remotely. Preserve that
                    // uncertainty and the original diagnostic, without replaying writes.
                    if let Err(audit) = AuditLogger::mark_batch_ack_resolution(
                        &self.target_pool,
                        &self.config.control_db,
                        &self.config.source_db_name,
                        epoch,
                        chunk,
                        &vec![AckResolution::PendingRetry; chunk.len()],
                    )
                    .await
                    {
                        tracing::error!(error=%audit, original_error=%original, "ACK retry audit failed");
                    }
                    return Err(original);
                }
            };
            crate::sync::fault::interrupt_if_requested(
                crate::sync::fault::FaultPoint::AfterAckBeforeLocalResolution,
            )?;
            AuditLogger::mark_batch_ack_resolution(
                &self.target_pool,
                &self.config.control_db,
                &self.config.source_db_name,
                epoch,
                chunk,
                &resolutions,
            )
            .await?;
            if resolutions.contains(&AckResolution::PendingEpochCheck) {
                return Err(CdcError::AckFailed(
                    "ACK v2: epoch changed or capture inactive".into(),
                )
                .into());
            }
        }
        Ok(())
    }

    async fn resolve_ack_v3_batches(
        &self,
        reader: &MariaDbCdcV3Reader,
        lock: &mut DistributedSyncLock,
        epoch: &str,
        records: &[CdcV3Record],
    ) -> Result<()> {
        for chunk in records.chunks(crate::cdc::ack_batch_v3::ACK_V3_BATCH_LIMIT) {
            lock.verify_connection().await?;
            let outcomes = match reader.acknowledge_batch_v3(epoch, chunk).await {
                Ok(o) => o,
                Err(original) => {
                    if let Err(audit) = AuditLogger::mark_batch_ack_resolution_v3(
                        &self.target_pool,
                        &self.config.control_db,
                        &self.config.source_db_name,
                        epoch,
                        chunk,
                        &vec![AckResolution::PendingRetry; chunk.len()],
                    )
                    .await
                    {
                        tracing::error!(error=%audit, original_error=%original, "ACK v3 retry audit failed");
                    }
                    return Err(original);
                }
            };
            crate::sync::fault::interrupt_if_requested(
                crate::sync::fault::FaultPoint::AfterAckBeforeLocalResolution,
            )?;
            let resolutions: Vec<AckResolution> = outcomes.iter().map(|o| o.resolution).collect();
            AuditLogger::mark_batch_ack_resolution_v3(
                &self.target_pool,
                &self.config.control_db,
                &self.config.source_db_name,
                epoch,
                chunk,
                &resolutions,
            )
            .await?;
            if resolutions.contains(&AckResolution::PendingEpochCheck) {
                return Err(CdcError::AckFailed(
                    "ACK v3: epoch changed or capture inactive".into(),
                )
                .into());
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_v3_measured(
        &self,
        run_id: Uuid,
        start_time: Instant,
        batch_size: usize,
        max_budget_secs: u64,
        run_reports: bool,
        is_dry_run: bool,
        sync_lock: &mut DistributedSyncLock,
        summary: &mut SyncEngineSummary,
    ) -> Result<()> {
        DatabaseService::verify_replica_v3_schema(&self.target_pool, &self.config.target_schema)
            .await?;

        let reader = MariaDbCdcV3Reader::new(self.source_pool.clone());
        let source_state = reader.get_state_v3().await?;
        if !source_state.capture_active {
            return Err(CdcError::CaptureInactive.into());
        }

        let local_state_opt =
            AuditLogger::get_local_state_v3(&self.target_pool, &self.config.control_db).await?;
        match local_state_opt {
            Some((ref local_epoch, ref local_manifest)) => {
                if local_epoch != &source_state.epoch {
                    return Err(CdcError::EpochMismatch {
                        source_epoch: source_state.epoch,
                        local_epoch: local_epoch.clone(),
                    }
                    .into());
                }
                if local_manifest != &source_state.manifest_sha256 {
                    return Err(SyncError::IntegrityValidationFailed(format!(
                        "Deriva de manifest_sha256 local: esperado {}, guardado {}",
                        source_state.manifest_sha256, local_manifest
                    ))
                    .into());
                }
            }
            None => {
                return Err(CdcError::BaselineMissing.into());
            }
        }

        if !is_dry_run {
            while start_time.elapsed().as_secs() < max_budget_secs {
                let unconfirmed = AuditLogger::get_unconfirmed_revisions_v3(
                    &self.target_pool,
                    &self.config.control_db,
                    &self.config.source_db_name,
                    &source_state.epoch,
                )
                .await?;
                if unconfirmed.is_empty() {
                    break;
                }
                self.resolve_ack_v3_batches(&reader, sync_lock, &source_state.epoch, &unconfirmed)
                    .await?;
            }
        }

        let mut loop_error: Option<String> = None;
        loop {
            let elapsed_secs = start_time.elapsed().as_secs();
            if elapsed_secs >= max_budget_secs {
                tracing::warn!(
                    elapsed_secs,
                    budget_secs = max_budget_secs,
                    "Presupuesto de ejecución CDC-16 v3 alcanzado"
                );
                break;
            }

            if !is_dry_run {
                sync_lock.verify_connection().await?;
                sync_lock.heartbeat().await?;
            }

            let snapshot = match reader
                .fetch_snapshot_batch_v3(batch_size, &self.target_pool, &self.config.target_schema)
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(error = %e, "Error leyendo snapshot CDC-16 v3 de origen");
                    loop_error = Some(e.to_string());
                    break;
                }
            };

            if snapshot.state.epoch != source_state.epoch {
                loop_error = Some(format!(
                    "Época rotada durante el lote v3: esperada {}, obtenida {}",
                    source_state.epoch, snapshot.state.epoch
                ));
                break;
            }
            if !snapshot.state.capture_active {
                loop_error = Some("Captura CDC-16 v3 desactivada durante el procesamiento".into());
                break;
            }
            if snapshot.records.is_empty() {
                break;
            }

            summary.total_leidos += snapshot.records.len();

            if !is_dry_run {
                sync_lock.verify_connection().await?;
            }

            let batch_res = match BatchProcessor::process_v3_snapshot_batch(
                &self.target_pool,
                &self.config.target_schema,
                &self.config.control_db,
                &self.config.source_db_name,
                &snapshot,
                run_id,
                self.config.periodo_activo,
                is_dry_run,
            )
            .await
            {
                Ok(res) => res,
                Err(e) => {
                    tracing::error!(error = %e, "Fallo al procesar lote CDC-16 v3 en destino");
                    loop_error = Some(e.to_string());
                    break;
                }
            };

            summary.inserts += batch_res.inserts;
            summary.updates += batch_res.updates;
            summary.deletes += batch_res.deletes;
            summary.no_ops += batch_res.no_ops;

            if !is_dry_run && !batch_res.confirmed_revisions.is_empty() {
                self.resolve_ack_v3_batches(
                    &reader,
                    sync_lock,
                    &snapshot.state.epoch,
                    &batch_res.confirmed_revisions,
                )
                .await?;
            }
        }

        if run_reports && loop_error.is_none() {
            let res = match self.config.report_mode() {
                crate::config::ReportMode::Incremental => {
                    ReportExecutor::process_pending_reports_incremental(
                        &self.target_pool,
                        &self.config.target_schema,
                        &self.config.control_db,
                        &self.config.reports_db,
                        &self.config.enabled_periods,
                        self.config.execute_reports,
                        !is_dry_run,
                    )
                    .await
                }
                crate::config::ReportMode::Full => {
                    ReportExecutor::process_pending_reports(
                        &self.target_pool,
                        &self.config.control_db,
                        &self.config.reports_db,
                        &self.config.enabled_periods,
                        self.config.execute_reports,
                        !is_dry_run,
                    )
                    .await
                }
            };
            match res {
                Ok(reps) => summary.reportes_procesados = reps,
                Err(e) => {
                    tracing::warn!(error = %e, "Fallo durante refresco de reportes pendientes v3");
                }
            }
        }

        summary.duracion_ms = start_time.elapsed().as_millis();
        if let Some(err) = loop_error {
            return Err(crate::error::SyncAppError::Internal(err));
        }
        Ok(())
    }

    async fn run_measured(
        &self,
        _tables: &[CrmTable],
        batch_size: usize,
        max_budget_secs: u64,
        run_reports: bool,
        is_dry_run: bool,
    ) -> Result<SyncEngineSummary> {
        let run_id = Uuid::new_v4();
        let start_time = Instant::now();

        tracing::info!(
            run_id = %run_id,
            mode = "cdc",
            dry_run = is_dry_run,
            target_schema = %self.config.target_schema,
            control_db = %self.config.control_db,
            batch_size = batch_size,
            budget_secs = max_budget_secs,
            "Iniciando motor de sincronización incremental V3..."
        );

        // Lab authorization must precede even lock/audit writes.
        let authorized =
            crate::sync::fault::authorize_lab(&self.config, &self.source_pool, &self.target_pool)
                .await?;
        // 1. Adquirir bloqueo exclusivo de sincronización con conexión dedicada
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
            sync_lock.acquire(10).await?;
        }

        let mut summary = SyncEngineSummary {
            run_id,
            ..Default::default()
        };
        let mut run_started = false;
        let outcome: Result<()> = crate::sync::fault::LAB_AUTHORIZED.scope(
            authorized, async {
        // 2. Registrar inicio de ejecución en tabla de auditoría crm_sync_runs
        if !is_dry_run {
            AuditLogger::recover_abandoned_runs(&self.target_pool, &self.config.control_db, &self.config.source_db_name).await?;
            AuditLogger::start_run(
                &self.target_pool,
                &self.config.control_db,
                run_id,
                "cdc",
                is_dry_run,
            )
            .await?;
            run_started = true;
            sqlx::query(&format!("UPDATE `{}`.crm_sync_runs SET detalles_json=JSON_OBJECT('source',?) WHERE run_id=?", self.config.control_db))
                .bind(&self.config.source_db_name).bind(run_id.to_string())
                .execute(&self.target_pool).await.map_err(|e| crate::error::SyncAppError::Internal(format!("Run scope audit: {e}")))?;
        }

        if self.config.protocol == CdcProtocol::V3 {
            return self
                .run_v3_measured(
                    run_id,
                    start_time,
                    batch_size,
                    max_budget_secs,
                    run_reports,
                    is_dry_run,
                    &mut sync_lock,
                    &mut summary,
                )
                .await;
        }

        let reader = MariaDbDirtyTableReader::new(self.source_pool.clone());

        // 3. Control estricto de época y estado CDC en origen
        let source_state = reader.get_state().await?;
        if !source_state.capture_active {
            tracing::error!(
                "Captura CDC inactiva en origen (capture_active = 0). Deteniendo sincronización."
            );
            return Err(CdcError::CaptureInactive.into());
        }

        // Validar contra la época almacenada persistentemente en el VPS
        let local_epoch_opt =
            AuditLogger::get_local_epoch(&self.target_pool, &self.config.control_db).await?;
        match local_epoch_opt {
            Some(ref local_epoch) if local_epoch != &source_state.epoch => {
                tracing::error!(
                    source_epoch = %source_state.epoch,
                    local_epoch = %local_epoch,
                    "Rotación o discrepancia de época detectada. Deteniendo procesamiento y confirmaciones hasta reconciliación validada."
                );
                return Err(CdcError::EpochMismatch {
                    source_epoch: source_state.epoch,
                    local_epoch: local_epoch.clone(),
                }
                .into());
            }
            None => {
                tracing::error!(
                    source_epoch = %source_state.epoch,
                    control_db = %self.config.control_db,
                    "No existe un baseline inicial validado en el VPS. Se rechaza la adopción automática de época. Ejecute bootstrap primero."
                );
                return Err(CdcError::BaselineMissing.into());
            }
            _ => {}
        }

        // Recover bounded pages, respecting the same execution budget. A lost
        // reply remains pending and ends this run instead of spinning on dirty.
        if !is_dry_run {
            while start_time.elapsed().as_secs() < max_budget_secs {
                let unconfirmed = AuditLogger::get_unconfirmed_revisions(
                    &self.target_pool, &self.config.control_db,
                    &self.config.source_db_name, &source_state.epoch,
                ).await?;
                if unconfirmed.is_empty() { break; }
                self.resolve_ack_batches(&reader, &mut sync_lock, &source_state.epoch, &unconfirmed).await?;
            }
        }

        // 5. Bucle de procesamiento por lotes limitados bajo snapshot consistente
        let mut loop_error: Option<String> = None;

        loop {
            // Verificar presupuesto de tiempo
            let elapsed_secs = start_time.elapsed().as_secs();
            if elapsed_secs >= max_budget_secs {
                tracing::warn!(
                    elapsed_secs = elapsed_secs,
                    budget_secs = max_budget_secs,
                    "Presupuesto de ejecución alcanzado, pausando ciclo para la siguiente ejecución programada"
                );
                break;
            }

            // Actualizar heartbeat del lock y verificar conexión
            if !is_dry_run {
                sync_lock.verify_connection().await?;
                sync_lock.heartbeat().await?;
            }

            // Leer lote consistente: claves, estado y filas de negocio bajo una sola transacción corta
            let snapshot = match reader.fetch_snapshot_batch(batch_size).await {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(error = %e, "Error leyendo snapshot CDC de origen");
                    loop_error = Some(e.to_string());
                    break;
                }
            };

            // Validar que la época no haya cambiado durante el procesamiento
            if snapshot.state.epoch != source_state.epoch {
                let err_msg = format!(
                    "Época rotada durante el lote: esperada {}, obtenida {}",
                    source_state.epoch, snapshot.state.epoch
                );
                tracing::error!(err_msg);
                loop_error = Some(err_msg);
                break;
            }

            if !snapshot.state.capture_active {
                let err_msg = "La captura CDC fue desactivada en origen durante el procesamiento";
                tracing::error!(err_msg);
                loop_error = Some(err_msg.to_string());
                break;
            }

            if snapshot.records.is_empty() {
                tracing::debug!("No hay más registros CDC pendientes en este ciclo");
                break;
            }

            summary.total_leidos += snapshot.records.len();

            // Verificar propiedad del lock antes de escrituras críticas en réplica
            if !is_dry_run {
                sync_lock.verify_connection().await?;
            }

            // Procesar lote transaccionalmente en réplica
            let batch_res = match BatchProcessor::process_snapshot_batch(
                &self.target_pool,
                &self.config.target_schema,
                &self.config.control_db,
                &self.config.source_db_name,
                &snapshot,
                run_id,
                self.config.periodo_activo,
                is_dry_run,
            )
            .await
            {
                Ok(res) => res,
                Err(e) => {
                    tracing::error!(error = %e, "Fallo al procesar lote en destino");
                    loop_error = Some(e.to_string());
                    break;
                }
            };

            summary.inserts += batch_res.inserts;
            summary.updates += batch_res.updates;
            summary.deletes += batch_res.deletes;
            summary.no_ops += batch_res.no_ops;

            // Only committed, individually audited revisions are eligible.
            if !is_dry_run && !batch_res.confirmed_revisions.is_empty() {
                self.resolve_ack_batches(&reader, &mut sync_lock, &snapshot.state.epoch,
                    &batch_res.confirmed_revisions).await?;
            }

            if loop_error.is_some() {
                break;
            }
        }

        // 6. Procesamiento seguro de reportes pendientes
        if run_reports && loop_error.is_none() {
            tracing::info!("Verificando cola de reportes pendientes tras replicación...");
            let res = match self.config.report_mode() {
                crate::config::ReportMode::Incremental => {
                    ReportExecutor::process_pending_reports_incremental(
                        &self.target_pool,
                        &self.config.target_schema,
                        &self.config.control_db,
                        &self.config.reports_db,
                        &self.config.enabled_periods,
                        self.config.execute_reports,
                        !is_dry_run,
                    )
                    .await
                }
                crate::config::ReportMode::Full => {
                    ReportExecutor::process_pending_reports(
                        &self.target_pool,
                        &self.config.control_db,
                        &self.config.reports_db,
                        &self.config.enabled_periods,
                        self.config.execute_reports,
                        !is_dry_run,
                    )
                    .await
                }
            };
            match res {
                Ok(reps) => summary.reportes_procesados = reps,
                Err(e) => {
                    tracing::warn!(error = %e, "Fallo durante refresco de reportes pendientes");
                }
            }
        }

        summary.duracion_ms = start_time.elapsed().as_millis();


        if let Some(err) = loop_error {
            return Err(crate::error::SyncAppError::Internal(err));
        }
        Ok(())
        }).await;

        summary.duracion_ms = start_time.elapsed().as_millis();
        // Every controlled exit, including ?, passes through this finalizer.
        let mut outcome = outcome;
        if !is_dry_run {
            if let Err(e) = sync_lock.release().await {
                tracing::error!(run_id = %run_id, error = %e, "Lock release failed");
                if outcome.is_ok() {
                    outcome = Err(e);
                }
            }
        }
        if run_started {
            let error = outcome.as_ref().err().map(ToString::to_string);
            if let Err(e) = AuditLogger::finish_run(
                &self.target_pool,
                &self.config.control_db,
                run_id,
                if outcome.is_ok() { "success" } else { "failed" },
                summary.total_leidos as u32,
                summary.inserts as u32,
                summary.updates as u32,
                summary.deletes as u32,
                summary.no_ops as u32,
                error.as_deref(),
                Some(serde_json::json!({"duracion_ms": summary.duracion_ms, "source": self.config.source_db_name,
                    "stages": crate::metrics::collector::STAGES.with(|m| m.lock().expect("metrics lock").clone())})),
            )
            .await
            {
                tracing::error!(run_id = %run_id, error = %e, original_error = ?error, "Run finalization failed");
                if outcome.is_ok() {
                    outcome = Err(e);
                }
            }
        }
        outcome?;
        Ok(summary)
    }
}
