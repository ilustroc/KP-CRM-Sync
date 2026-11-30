use crate::audit::logger::{AckResolution, AuditLogger};
use crate::cdc::consumer::MariaDbDirtyTableReader;
use crate::cdc::contract::{AckDiagnosis, AckStatus, CdcSourceReader};
use crate::config::AppConfig;
use crate::domain::table::CrmTable;
use crate::error::{CdcError, Result};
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

        // 2. Registrar inicio de ejecución en tabla de auditoría crm_sync_runs
        if !is_dry_run {
            AuditLogger::recover_abandoned_runs(&self.target_pool, &self.config.control_db).await?;
            AuditLogger::start_run(
                &self.target_pool,
                &self.config.control_db,
                run_id,
                "cdc",
                is_dry_run,
            )
            .await?;
        }

        let reader = MariaDbDirtyTableReader::new(self.source_pool.clone());
        let mut summary = SyncEngineSummary {
            run_id,
            ..Default::default()
        };

        // 3. Control estricto de época y estado CDC en origen
        let source_state = match reader.get_state().await {
            Ok(state) => state,
            Err(e) => {
                if !is_dry_run {
                    self.finish_controlled_failure(run_id, start_time, &e.to_string())
                        .await;
                    let _ = sync_lock.release().await;
                }
                return Err(e);
            }
        };
        if !source_state.capture_active {
            tracing::error!(
                "Captura CDC inactiva en origen (capture_active = 0). Deteniendo sincronización."
            );
            if !is_dry_run {
                self.finish_controlled_failure(
                    run_id,
                    start_time,
                    "Captura CDC inactiva en origen",
                )
                .await;
                let _ = sync_lock.release().await;
            }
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
                if !is_dry_run {
                    self.finish_controlled_failure(
                        run_id,
                        start_time,
                        "Discrepancia o rotación de época detectada",
                    )
                    .await;
                    let _ = sync_lock.release().await;
                }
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
                if !is_dry_run {
                    self.finish_controlled_failure(
                        run_id,
                        start_time,
                        "No existe baseline inicial validado",
                    )
                    .await;
                    let _ = sync_lock.release().await;
                }
                return Err(CdcError::BaselineMissing.into());
            }
            _ => {}
        }

        // 4. RECUPERACIÓN DE CONFIRMACIONES PENDIENTES TRAS CAÍDAS
        // Si la ejecución anterior hizo COMMIT en réplica pero cayó antes del ACK en MariaDB,
        // reintentamos ACK de forma segura y diagnosticamos rechazos.
        if !is_dry_run {
            if let Ok(unconfirmed) = AuditLogger::get_unconfirmed_revisions(
                &self.target_pool,
                &self.config.control_db,
                &self.config.source_db_name,
                &source_state.epoch,
            )
            .await
            {
                if !unconfirmed.is_empty() {
                    tracing::info!(
                        count = unconfirmed.len(),
                        "Recuperando revisiones pendientes de confirmación en origen..."
                    );
                    for rec in unconfirmed {
                        sync_lock.verify_connection().await?;
                        match reader
                            .acknowledge_revision(
                                &source_state.epoch,
                                &rec.tabla,
                                rec.fila_id,
                                &rec.revision,
                            )
                            .await
                        {
                            Ok(AckStatus::Confirmed) => {
                                AuditLogger::mark_revision_ack_resolution(
                                    &self.target_pool,
                                    &self.config.control_db,
                                    &self.config.source_db_name,
                                    &source_state.epoch,
                                    &rec.tabla,
                                    rec.fila_id,
                                    &rec.revision,
                                    AckResolution::Confirmed,
                                )
                                .await?;
                            }
                            Ok(AckStatus::Rejected) => {
                                match reader
                                    .diagnose_rejected_ack(
                                        &source_state.epoch,
                                        &rec.tabla,
                                        rec.fila_id,
                                        &rec.revision,
                                    )
                                    .await
                                {
                                    Ok(AckDiagnosis::EpochMismatchOrInactive) => {
                                        AuditLogger::mark_revision_ack_resolution(
                                            &self.target_pool,
                                            &self.config.control_db,
                                            &self.config.source_db_name,
                                            &source_state.epoch,
                                            &rec.tabla,
                                            rec.fila_id,
                                            &rec.revision,
                                            AckResolution::PendingEpochCheck,
                                        )
                                        .await?;
                                        tracing::warn!("Recuperación de ACK pausada: época cambiada o captura inactiva");
                                        break;
                                    }
                                    Ok(AckDiagnosis::Superseded { .. }) => {
                                        AuditLogger::mark_revision_ack_resolution(
                                            &self.target_pool,
                                            &self.config.control_db,
                                            &self.config.source_db_name,
                                            &source_state.epoch,
                                            &rec.tabla,
                                            rec.fila_id,
                                            &rec.revision,
                                            AckResolution::Superseded,
                                        )
                                        .await?;
                                    }
                                    Ok(AckDiagnosis::AlreadyAbsent) => {
                                        AuditLogger::mark_revision_ack_resolution(
                                            &self.target_pool,
                                            &self.config.control_db,
                                            &self.config.source_db_name,
                                            &source_state.epoch,
                                            &rec.tabla,
                                            rec.fila_id,
                                            &rec.revision,
                                            AckResolution::AlreadyAbsent,
                                        )
                                        .await?;
                                    }
                                    Ok(AckDiagnosis::SameRevisionStillPending { .. }) => {
                                        AuditLogger::mark_revision_ack_resolution(
                                            &self.target_pool,
                                            &self.config.control_db,
                                            &self.config.source_db_name,
                                            &source_state.epoch,
                                            &rec.tabla,
                                            rec.fila_id,
                                            &rec.revision,
                                            AckResolution::PendingRetry,
                                        )
                                        .await?;
                                        tracing::warn!("Recuperación de ACK: revisión aún presente en dirty; se mantiene como PendingRetry");
                                    }
                                    Err(e) => {
                                        tracing::warn!(error = %e, "Error diagnosticando ACK rechazado en recuperación; se mantiene pendiente");
                                        AuditLogger::mark_revision_ack_resolution(
                                            &self.target_pool,
                                            &self.config.control_db,
                                            &self.config.source_db_name,
                                            &source_state.epoch,
                                            &rec.tabla,
                                            rec.fila_id,
                                            &rec.revision,
                                            AckResolution::PendingRetry,
                                        )
                                        .await?;
                                    }
                                }
                            }
                            Err(e) => {
                                tracing::warn!(error = %e, "Error ejecutando ACK en recuperación; se mantiene pendiente");
                                AuditLogger::mark_revision_ack_resolution(
                                    &self.target_pool,
                                    &self.config.control_db,
                                    &self.config.source_db_name,
                                    &source_state.epoch,
                                    &rec.tabla,
                                    rec.fila_id,
                                    &rec.revision,
                                    AckResolution::PendingRetry,
                                )
                                .await?;
                            }
                        }
                    }
                }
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

            // Confirmar en MariaDB mediante stored procedure SOLO tras el COMMIT confirmado en réplica
            if !is_dry_run && !batch_res.confirmed_revisions.is_empty() {
                // Verificar que la conexión sigue manteniendo el GET_LOCK exclusivo antes de enviar ACKs
                sync_lock.verify_connection().await?;

                for rec in &batch_res.confirmed_revisions {
                    match reader
                        .acknowledge_revision(
                            &snapshot.state.epoch,
                            &rec.tabla,
                            rec.fila_id,
                            &rec.revision,
                        )
                        .await
                    {
                        Ok(AckStatus::Confirmed) => {
                            crate::sync::fault::interrupt_if_requested(
                                crate::sync::fault::FaultPoint::AfterAckBeforeLocalResolution,
                            )?;
                            AuditLogger::mark_revision_ack_resolution(
                                &self.target_pool,
                                &self.config.control_db,
                                &self.config.source_db_name,
                                &snapshot.state.epoch,
                                &rec.tabla,
                                rec.fila_id,
                                &rec.revision,
                                AckResolution::Confirmed,
                            )
                            .await?;
                        }
                        Ok(AckStatus::Rejected) => {
                            tracing::warn!(
                                tabla = %rec.tabla,
                                fila_id = rec.fila_id,
                                revision = %rec.revision,
                                "ACK devuelto con confirmed=0. Diagnosticando causa en origen..."
                            );
                            match reader
                                .diagnose_rejected_ack(
                                    &snapshot.state.epoch,
                                    &rec.tabla,
                                    rec.fila_id,
                                    &rec.revision,
                                )
                                .await
                            {
                                Ok(AckDiagnosis::EpochMismatchOrInactive) => {
                                    AuditLogger::mark_revision_ack_resolution(
                                        &self.target_pool,
                                        &self.config.control_db,
                                        &self.config.source_db_name,
                                        &snapshot.state.epoch,
                                        &rec.tabla,
                                        rec.fila_id,
                                        &rec.revision,
                                        AckResolution::PendingEpochCheck,
                                    )
                                    .await?;
                                    let err_msg = "Época modificada o captura desactivada en origen durante ACK";
                                    tracing::error!(err_msg);
                                    loop_error = Some(err_msg.into());
                                    break;
                                }
                                Ok(AckDiagnosis::Superseded { .. }) => {
                                    AuditLogger::mark_revision_ack_resolution(
                                        &self.target_pool,
                                        &self.config.control_db,
                                        &self.config.source_db_name,
                                        &snapshot.state.epoch,
                                        &rec.tabla,
                                        rec.fila_id,
                                        &rec.revision,
                                        AckResolution::Superseded,
                                    )
                                    .await?;
                                }
                                Ok(AckDiagnosis::AlreadyAbsent) => {
                                    AuditLogger::mark_revision_ack_resolution(
                                        &self.target_pool,
                                        &self.config.control_db,
                                        &self.config.source_db_name,
                                        &snapshot.state.epoch,
                                        &rec.tabla,
                                        rec.fila_id,
                                        &rec.revision,
                                        AckResolution::AlreadyAbsent,
                                    )
                                    .await?;
                                }
                                Ok(AckDiagnosis::SameRevisionStillPending { .. }) => {
                                    tracing::warn!(
                                        tabla = %rec.tabla,
                                        fila_id = rec.fila_id,
                                        revision = %rec.revision,
                                        "ACK devuelto con confirmed=0 y misma revisión aún en cola dirty. Se mantiene como PendingRetry."
                                    );
                                    AuditLogger::mark_revision_ack_resolution(
                                        &self.target_pool,
                                        &self.config.control_db,
                                        &self.config.source_db_name,
                                        &snapshot.state.epoch,
                                        &rec.tabla,
                                        rec.fila_id,
                                        &rec.revision,
                                        AckResolution::PendingRetry,
                                    )
                                    .await?;
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        error = %e,
                                        tabla = %rec.tabla,
                                        fila_id = rec.fila_id,
                                        revision = %rec.revision,
                                        "Error de red diagnosticando ACK rechazado. Se conserva pendiente como PendingRetry."
                                    );
                                    AuditLogger::mark_revision_ack_resolution(
                                        &self.target_pool,
                                        &self.config.control_db,
                                        &self.config.source_db_name,
                                        &snapshot.state.epoch,
                                        &rec.tabla,
                                        rec.fila_id,
                                        &rec.revision,
                                        AckResolution::PendingRetry,
                                    )
                                    .await?;
                                }
                            }
                        }
                        Err(e) => {
                            tracing::error!(
                                error = %e,
                                tabla = %rec.tabla,
                                fila_id = rec.fila_id,
                                revision = %rec.revision,
                                "Fallo de red al ejecutar ACK en origen. Se conserva pendiente como PendingRetry."
                            );
                            AuditLogger::mark_revision_ack_resolution(
                                &self.target_pool,
                                &self.config.control_db,
                                &self.config.source_db_name,
                                &snapshot.state.epoch,
                                &rec.tabla,
                                rec.fila_id,
                                &rec.revision,
                                AckResolution::PendingRetry,
                            )
                            .await?;
                        }
                    }
                }
            }

            if loop_error.is_some() {
                break;
            }
        }

        // 6. Procesamiento seguro de reportes pendientes
        if run_reports && loop_error.is_none() {
            tracing::info!("Verificando cola de reportes pendientes tras replicación...");
            match ReportExecutor::process_pending_reports(
                &self.target_pool,
                &self.config.control_db,
                &self.config.reports_db,
                &self.config.enabled_periods,
                self.config.execute_reports,
                !is_dry_run,
            )
            .await
            {
                Ok(reps) => summary.reportes_procesados = reps,
                Err(e) => {
                    tracing::warn!(error = %e, "Fallo durante refresco de reportes pendientes");
                }
            }
        }

        summary.duracion_ms = start_time.elapsed().as_millis();

        // 7. Registrar resultado final y liberar bloqueo
        if !is_dry_run {
            let status = if loop_error.is_some() {
                "failed"
            } else {
                "success"
            };

            let _ = AuditLogger::finish_run(
                &self.target_pool,
                &self.config.control_db,
                run_id,
                status,
                summary.total_leidos as u32,
                summary.inserts as u32,
                summary.updates as u32,
                summary.deletes as u32,
                summary.no_ops as u32,
                loop_error.as_deref(),
                Some(serde_json::json!({
                    "duracion_ms": summary.duracion_ms,
                    "reportes_procesados": summary.reportes_procesados,
                    "target_schema": self.config.target_schema,
                    "control_db": self.config.control_db,
                    "epoch": source_state.epoch,
                    "dry_run": is_dry_run,
                })),
            )
            .await;

            sync_lock.release().await?;
        }

        if let Some(err) = loop_error {
            return Err(crate::error::SyncAppError::Internal(err));
        }

        tracing::info!(
            run_id = %run_id,
            duracion_ms = summary.duracion_ms,
            leidos = summary.total_leidos,
            inserts = summary.inserts,
            updates = summary.updates,
            deletes = summary.deletes,
            no_ops = summary.no_ops,
            reportes = summary.reportes_procesados,
            "Sincronización incremental finalizada con éxito"
        );

        Ok(summary)
    }

    async fn finish_controlled_failure(&self, run_id: Uuid, start: Instant, error: &str) {
        let _ = AuditLogger::finish_run(
            &self.target_pool, &self.config.control_db, run_id, "failed", 0, 0, 0, 0, 0,
            Some(error), Some(serde_json::json!({"duracion_ms": start.elapsed().as_millis(), "controlled_failure": true})),
        ).await;
    }
}
