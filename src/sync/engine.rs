use crate::audit::AuditLogger;
use crate::cdc::consumer::MariaDbDirtyTableReader;
use crate::cdc::contract::{CdcRecord, CdcSourceReader};
use crate::config::AppConfig;
use crate::domain::table::CrmTable;
use crate::error::Result;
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
        tables: &[CrmTable],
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
            tables = ?tables.iter().map(|t| t.table_name()).collect::<Vec<_>>(),
            batch_size = batch_size,
            budget_secs = max_budget_secs,
            "Iniciando motor de sincronización incremental V3..."
        );

        // 1. Adquirir bloqueo exclusivo de sincronización
        let mut sync_lock = DistributedSyncLock::new(self.target_pool.clone(), run_id);
        if !is_dry_run {
            sync_lock.acquire(10).await?;
        }

        // 2. Registrar inicio de ejecución en kp_control
        if !is_dry_run {
            AuditLogger::start_run(&self.target_pool, run_id, "cdc", is_dry_run).await?;
        }

        let reader = MariaDbDirtyTableReader::new(self.source_pool.clone());
        let mut summary = SyncEngineSummary {
            run_id,
            ..Default::default()
        };

        // 3. RECUPERACIÓN ANTE CAÍDAS:
        // Si existen revisiones que ya se aplicaron en la réplica pero el proceso anterior cayó antes de enviar ACK a Hostinger,
        // enviar ACK ahora para garantizar que la cola en origen avance sin duplicar datos en destino.
        if !is_dry_run {
            if let Ok(unconfirmed) = AuditLogger::get_unconfirmed_revisions(&self.target_pool).await
            {
                if !unconfirmed.is_empty() {
                    tracing::info!(
                        count = unconfirmed.len(),
                        "Recuperando revisiones aplicadas previamente sin confirmación en origen..."
                    );
                    let mut unconfirmed_records = Vec::new();
                    for (table, row_id, revision_id) in unconfirmed {
                        unconfirmed_records.push(CdcRecord {
                            id: 0,
                            table,
                            row_id,
                            action: crate::cdc::contract::CdcAction::Update,
                            revision_id,
                            created_at_utc: chrono::Utc::now(),
                        });
                    }
                    let _ = reader.acknowledge_revisions(&unconfirmed_records).await;
                    let _ = AuditLogger::mark_revisions_confirmed(
                        &self.target_pool,
                        &unconfirmed_records,
                    )
                    .await;
                }
            }
        }

        // 4. Bucle de procesamiento por lotes limitados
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

            // Actualizar heartbeat del lock
            let _ = sync_lock.heartbeat().await;

            // Leer lote de la cola CDC de origen
            let records = match reader.fetch_pending_batch(tables, batch_size).await {
                Ok(recs) => recs,
                Err(e) => {
                    tracing::error!(error = %e, "Error leyendo lote CDC de origen");
                    loop_error = Some(e.to_string());
                    break;
                }
            };

            if records.is_empty() {
                tracing::debug!("No hay más registros CDC pendientes en este ciclo");
                break;
            }

            summary.total_leidos += records.len();

            // Procesar lote transaccionalmente
            let batch_res = match BatchProcessor::process_batch(
                &self.source_pool,
                &self.target_pool,
                run_id,
                &records,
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

            // Confirmar en Hostinger exclusivamente las revisiones consolidadas en MySQL
            if !is_dry_run && !batch_res.confirmed_revisions.is_empty() {
                if let Err(e) = reader
                    .acknowledge_revisions(&batch_res.confirmed_revisions)
                    .await
                {
                    tracing::error!(error = %e, "Fallo al confirmar revisiones en origen (se reintentará en el siguiente ciclo)");
                } else {
                    let _ = AuditLogger::mark_revisions_confirmed(
                        &self.target_pool,
                        &batch_res.confirmed_revisions,
                    )
                    .await;
                }
            }
        }

        // 5. Procesamiento de reportes pendientes
        if run_reports && loop_error.is_none() {
            tracing::info!("Procesando cola de reportes pendientes tras replicación...");
            match ReportExecutor::process_pending_reports(&self.target_pool, !is_dry_run).await {
                Ok(reps) => summary.reportes_procesados = reps,
                Err(e) => {
                    tracing::warn!(error = %e, "Fallo durante refresco de reportes pendientes");
                }
            }
        }

        summary.duracion_ms = start_time.elapsed().as_millis();

        // 6. Registrar resultado final y liberar bloqueo
        if !is_dry_run {
            let status = if loop_error.is_some() {
                "failed"
            } else {
                "success"
            };

            let _ = AuditLogger::finish_run(
                &self.target_pool,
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
}
