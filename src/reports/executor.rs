use crate::error::{ReportError, Result};
use crate::reports::period::PeriodManager;
use crate::reports::queue::ReportQueue;
use sqlx::{Column, MySqlPool, Row};

pub struct ReportExecutor;

impl ReportExecutor {
    /// Ejecuta el refresco de gestores para el reporte prioritario
    pub async fn refresh_nuevo_gestor(
        pool: &MySqlPool,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
    ) -> Result<u64> {
        // Validación obligatoria contra periodos habilitados (desacoplado de hardcode)
        if !PeriodManager::is_period_enabled(periodo, enabled_periods) {
            return Err(ReportError::UnauthorizedPeriod(periodo).into());
        }

        let apply_param: i32 = if apply { 1 } else { 0 };
        let call_sql = "CALL kp_reportes.sp_refresh_nuevo_gestor(?, ?)";

        tracing::info!(
            periodo = periodo,
            apply = apply,
            "Ejecutando procedimiento almacenado kp_reportes.sp_refresh_nuevo_gestor..."
        );

        let row = sqlx::query(call_sql)
            .bind(periodo)
            .bind(apply_param)
            .fetch_one(pool)
            .await
            .map_err(|e| ReportError::ProcedureExecutionFailed {
                procedure: "kp_reportes.sp_refresh_nuevo_gestor".into(),
                source: e,
            })?;

        let cols: Vec<&str> = row.columns().iter().map(|c| c.name()).collect();
        tracing::debug!(columns = ?cols, "Resultado devuelto por procedimiento");

        let affected: u64 = if apply {
            row.try_get::<i64, _>("filas_actualizadas")
                .or_else(|_| {
                    row.try_get::<u64, _>("filas_actualizadas")
                        .map(|v| v as i64)
                })
                .or_else(|_| {
                    row.try_get::<i32, _>("filas_actualizadas")
                        .map(|v| v as i64)
                })
                .or_else(|_| {
                    row.try_get::<u32, _>("filas_actualizadas")
                        .map(|v| v as i64)
                })
                .or_else(|_| row.try_get::<i64, _>(0))
                .or_else(|_| row.try_get::<u64, _>(0).map(|v| v as i64))
                .or_else(|_| row.try_get::<i32, _>(0).map(|v| v as i64))
                .unwrap_or(0) as u64
        } else {
            row.try_get::<i64, _>("filas_a_modificar")
                .or_else(|_| row.try_get::<u64, _>("filas_a_modificar").map(|v| v as i64))
                .or_else(|_| row.try_get::<i32, _>("filas_a_modificar").map(|v| v as i64))
                .or_else(|_| row.try_get::<u32, _>("filas_a_modificar").map(|v| v as i64))
                .or_else(|_| row.try_get::<i64, _>(0))
                .or_else(|_| row.try_get::<u64, _>(0).map(|v| v as i64))
                .or_else(|_| row.try_get::<i32, _>(0).map(|v| v as i64))
                .unwrap_or(0) as u64
        };

        tracing::info!(
            periodo = periodo,
            apply = apply,
            filas_afectadas = affected,
            "Procedimiento sp_refresh_nuevo_gestor ejecutado exitosamente"
        );

        Ok(affected)
    }

    /// Procesa las tareas pendientes en la cola persistente de reportes.
    /// Si `execute_reports` es false, preserva las tareas en estado 'deferred' para ser procesadas
    /// por el cron /usr/local/sbin/kp-refresh-reportes sin interferencias.
    pub async fn process_pending_reports(
        pool: &MySqlPool,
        enabled_periods: &[u32],
        execute_reports: bool,
        apply: bool,
    ) -> Result<usize> {
        let pending = ReportQueue::fetch_pending(pool, 50).await?;
        if pending.is_empty() {
            tracing::debug!("No hay reportes pendientes en la cola");
            return Ok(0);
        }

        if !execute_reports {
            tracing::info!(
                total = pending.len(),
                "Ejecución de reportes deshabilitada en esta instancia (delegada al servicio del VPS). Tareas preservadas en crm_sync_reportes_pendientes."
            );
            return Ok(0);
        }

        tracing::info!(
            total = pending.len(),
            "Procesando tareas pendientes en cola de reportes..."
        );

        let mut completed = 0;

        for item in pending {
            if !PeriodManager::is_period_enabled(item.periodo, enabled_periods) {
                tracing::warn!(
                    periodo = item.periodo,
                    "Periodo no habilitado para actualización, conservando reporte como pendiente"
                );
                let _ = ReportQueue::update_status(
                    pool,
                    item.id,
                    "period_not_enabled",
                    Some("Periodo no habilitado en configuración"),
                )
                .await;
                continue;
            }

            let res = match item.reporte_codigo.as_str() {
                "sp_refresh_nuevo_gestor" | "asignaciones" => {
                    Self::refresh_nuevo_gestor(pool, item.periodo, enabled_periods, apply).await
                }
                other => {
                    tracing::warn!(codigo = other, "Reporte no implementado todavía, omitiendo");
                    Ok(0)
                }
            };

            match res {
                Ok(_) => {
                    if apply {
                        let _ = ReportQueue::update_status(pool, item.id, "completed", None).await;
                    }
                    completed += 1;
                }
                Err(e) => {
                    tracing::error!(
                        task_id = item.id,
                        error = %e,
                        "Fallo al procesar tarea de reporte"
                    );
                    let _ =
                        ReportQueue::update_status(pool, item.id, "failed", Some(&e.to_string()))
                            .await;
                }
            }
        }

        Ok(completed)
    }
}
