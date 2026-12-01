use crate::error::{ReportError, Result};
use crate::reports::incremental::{
    AffectedClientGroup, IncrementalReportResolver, IncrementalReportSummary,
};
use crate::reports::period::PeriodManager;
use crate::reports::queue::ReportQueue;
use sqlx::{Column, MySqlPool, Row};
use std::collections::BTreeMap;
use uuid::Uuid;

pub struct ReportExecutor;

impl ReportExecutor {
    /// Ejecuta el refresco incremental de NUEVO_GESTOR para un conjunto acotado de grupos
    /// `DOCUMENTO + ENTIDAD + COSECHA` mediante `sp_refresh_nuevo_gestor_incremental_202612`.
    pub async fn refresh_nuevo_gestor_incremental(
        pool: &MySqlPool,
        reports_db: &str,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
        execution_run_id: &str,
        groups: &[AffectedClientGroup],
    ) -> Result<IncrementalReportSummary> {
        if !PeriodManager::is_period_enabled(periodo, enabled_periods) {
            return Err(ReportError::UnauthorizedPeriod(periodo).into());
        }

        let apply_param: i32 = if apply { 1 } else { 0 };
        let groups_json =
            serde_json::to_string(groups).map_err(|e| ReportError::ProcedureExecutionFailed {
                procedure: format!("{}.sp_refresh_nuevo_gestor_incremental_202612", reports_db),
                source: sqlx::Error::Protocol(format!("JSON serialize failed: {e}")),
            })?;

        let call_sql = format!(
            "CALL `{}`.`sp_refresh_nuevo_gestor_incremental_202612`(?, ?, ?, ?)",
            reports_db
        );

        tracing::info!(
            reports_db = reports_db,
            periodo = periodo,
            apply = apply,
            grupos = groups.len(),
            "Ejecutando sp_refresh_nuevo_gestor_incremental_202612..."
        );

        let rows = sqlx::query(&call_sql)
            .bind(periodo)
            .bind(apply_param)
            .bind(execution_run_id)
            .bind(&groups_json)
            .fetch_all(pool)
            .await
            .map_err(|e| ReportError::ProcedureExecutionFailed {
                procedure: format!("{}.sp_refresh_nuevo_gestor_incremental_202612", reports_db),
                source: e,
            })?;

        let row = rows
            .into_iter()
            .find(|r| {
                r.columns()
                    .iter()
                    .any(|c| c.name().eq_ignore_ascii_case("PERIODO"))
            })
            .ok_or_else(|| ReportError::ProcedureExecutionFailed {
                procedure: format!("{}.sp_refresh_nuevo_gestor_incremental_202612", reports_db),
                source: sqlx::Error::RowNotFound,
            })?;

        let decode_u64 = |idx: usize, col: &str| -> u64 {
            row.try_get::<u64, _>(col)
                .or_else(|_| row.try_get::<i64, _>(col).map(|v| v.max(0) as u64))
                .or_else(|_| row.try_get::<u32, _>(col).map(u64::from))
                .or_else(|_| row.try_get::<i32, _>(col).map(|v| v.max(0) as u64))
                .or_else(|_| row.try_get::<u64, _>(idx))
                .or_else(|_| row.try_get::<i64, _>(idx).map(|v| v.max(0) as u64))
                .or_else(|_| row.try_get::<i32, _>(idx).map(|v| v.max(0) as u64))
                .unwrap_or(0)
        };
        let decode_str = |idx: usize, col: &str| -> String {
            match row.try_get::<String, _>(col) {
                Ok(s) => s,
                Err(_) => match row.try_get::<Vec<u8>, _>(col) {
                    Ok(b) => String::from_utf8_lossy(&b).into_owned(),
                    Err(_) => match row.try_get::<String, _>(idx) {
                        Ok(s) => s,
                        Err(_) => row
                            .try_get::<Vec<u8>, _>(idx)
                            .map(|b| String::from_utf8_lossy(&b).into_owned())
                            .unwrap_or_default(),
                    },
                },
            }
        };

        let exc_raw = decode_str(9, "EXCEPCIONES_JSON");
        let excepciones_json: serde_json::Value =
            serde_json::from_str(&exc_raw).unwrap_or(serde_json::Value::Array(Vec::new()));

        let summary = IncrementalReportSummary {
            periodo: decode_u64(0, "PERIODO") as u32,
            mode: decode_str(1, "MODO"),
            execution_id: decode_str(2, "EJECUCION"),
            grupos_evaluados: decode_u64(3, "GRUPOS_EVALUADOS"),
            cambios_detectados: decode_u64(4, "CAMBIOS_DETECTADOS"),
            excepciones: decode_u64(5, "EXCEPCIONES"),
            registrados: decode_u64(6, "REGISTRADOS"),
            actualizados: decode_u64(7, "ACTUALIZADOS"),
            resultado: decode_str(8, "RESULTADO"),
            excepciones_json,
        };

        tracing::info!(
            periodo = summary.periodo,
            mode = %summary.mode,
            grupos_evaluados = summary.grupos_evaluados,
            cambios_detectados = summary.cambios_detectados,
            excepciones = summary.excepciones,
            actualizados = summary.actualizados,
            resultado = %summary.resultado,
            "sp_refresh_nuevo_gestor_incremental_202612 completado"
        );

        Ok(summary)
    }

    /// Resuelve cambios desde `crm_sync_cambios` para `run_ids` dados y ejecuta
    /// `sp_refresh_nuevo_gestor_incremental_202612` sin consultar la cartera completa.
    #[allow(clippy::too_many_arguments)]
    pub async fn refresh_incremental_for_run_ids(
        pool: &MySqlPool,
        target_schema: &str,
        control_db: &str,
        reports_db: &str,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
        run_ids: &[String],
    ) -> Result<IncrementalReportSummary> {
        let groups = IncrementalReportResolver::resolve_affected_groups_for_runs(
            pool,
            control_db,
            target_schema,
            run_ids,
        )
        .await?;
        let exec_id = Uuid::new_v4().to_string();
        Self::refresh_nuevo_gestor_incremental(
            pool,
            reports_db,
            periodo,
            enabled_periods,
            apply,
            &exec_id,
            &groups,
        )
        .await
    }

    /// Procesa las tareas pendientes de `crm_sync_reportes_pendientes` de manera incremental,
    /// coalesciendo tareas por periodo, recuperando huérfanas `in_progress` y manteniendo idempotencia.
    #[allow(clippy::too_many_arguments)]
    pub async fn process_pending_reports_incremental(
        pool: &MySqlPool,
        target_schema: &str,
        control_db: &str,
        reports_db: &str,
        enabled_periods: &[u32],
        execute_reports: bool,
        apply: bool,
    ) -> Result<usize> {
        let pending = ReportQueue::fetch_pending_incremental(
            pool,
            control_db,
            5000,
            apply && execute_reports,
        )
        .await?;
        if pending.is_empty() {
            tracing::debug!("No hay reportes incrementales pendientes en la cola");
            return Ok(0);
        }

        if !execute_reports {
            tracing::info!(
                total = pending.len(),
                "Ejecución de reportes deshabilitada (KP_SYNC_EXECUTE_REPORTS=false). Tareas preservadas."
            );
            return Ok(0);
        }

        let mut by_period: BTreeMap<u32, Vec<crate::reports::queue::PendingReportItem>> =
            BTreeMap::new();
        let mut unauthorized_ids = Vec::new();
        for item in pending {
            if !PeriodManager::is_period_enabled(item.periodo, enabled_periods) {
                unauthorized_ids.push(item.id);
                continue;
            }
            match item.reporte_codigo.as_str() {
                "sp_refresh_nuevo_gestor" | "asignaciones" => {
                    by_period.entry(item.periodo).or_default().push(item);
                }
                other => {
                    tracing::warn!(codigo = other, "Reporte no implementado todavía, omitiendo");
                }
            }
        }

        if apply && !unauthorized_ids.is_empty() {
            ReportQueue::mark_batch_status(
                pool,
                control_db,
                &unauthorized_ids,
                "period_not_enabled",
                Some("Periodo no habilitado en configuración"),
            )
            .await?;
        }

        let mut completed_count = 0usize;
        for (periodo, items) in by_period {
            let ids: Vec<u64> = items.iter().map(|i| i.id).collect();
            let run_ids: Vec<String> = items.iter().map(|i| i.run_id.clone()).collect();

            if apply {
                ReportQueue::mark_batch_status(pool, control_db, &ids, "in_progress", None).await?;
            }

            match Self::refresh_incremental_for_run_ids(
                pool,
                target_schema,
                control_db,
                reports_db,
                periodo,
                enabled_periods,
                apply,
                &run_ids,
            )
            .await
            {
                Ok(_) => {
                    if apply {
                        ReportQueue::mark_batch_status(pool, control_db, &ids, "completed", None)
                            .await?;
                    }
                    completed_count += ids.len();
                }
                Err(e) => {
                    tracing::error!(
                        periodo = periodo,
                        tasks = ids.len(),
                        error = %e,
                        "Fallo en refresco incremental de reportes"
                    );
                    if apply {
                        let _ = ReportQueue::mark_batch_status(
                            pool,
                            control_db,
                            &ids,
                            "failed",
                            Some(&e.to_string()),
                        )
                        .await;
                    }
                    return Err(e);
                }
            }
        }

        Ok(completed_count)
    }

    /// Ejecuta el refresco de gestores para el reporte prioritario
    pub async fn refresh_nuevo_gestor(
        pool: &MySqlPool,
        reports_db: &str,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
    ) -> Result<u64> {
        // Validación obligatoria contra periodos habilitados (desacoplado de hardcode)
        if !PeriodManager::is_period_enabled(periodo, enabled_periods) {
            return Err(ReportError::UnauthorizedPeriod(periodo).into());
        }

        let apply_param: i32 = if apply { 1 } else { 0 };
        let call_sql = format!("CALL `{}`.`sp_refresh_nuevo_gestor`(?, ?)", reports_db);

        tracing::info!(
            reports_db = reports_db,
            periodo = periodo,
            apply = apply,
            "Ejecutando procedimiento almacenado sp_refresh_nuevo_gestor..."
        );

        let row = sqlx::query(&call_sql)
            .bind(periodo)
            .bind(apply_param)
            .fetch_one(pool)
            .await
            .map_err(|e| ReportError::ProcedureExecutionFailed {
                procedure: format!("{}.sp_refresh_nuevo_gestor", reports_db),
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
        control_db: &str,
        reports_db: &str,
        enabled_periods: &[u32],
        execute_reports: bool,
        apply: bool,
    ) -> Result<usize> {
        let pending = ReportQueue::fetch_pending(pool, control_db, 50).await?;
        if pending.is_empty() {
            tracing::debug!("No hay reportes pendientes en la cola");
            return Ok(0);
        }

        if !execute_reports {
            tracing::info!(
                total = pending.len(),
                "Ejecución de reportes deshabilitada en esta instancia (KP_SYNC_EXECUTE_REPORTS=false). Tareas preservadas en crm_sync_reportes_pendientes."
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
                if apply {
                    let _ = ReportQueue::update_status(
                        pool,
                        control_db,
                        item.id,
                        "period_not_enabled",
                        Some("Periodo no habilitado en configuración"),
                    )
                    .await;
                }
                continue;
            }

            let res = match item.reporte_codigo.as_str() {
                "sp_refresh_nuevo_gestor" | "asignaciones" => {
                    Self::refresh_nuevo_gestor(
                        pool,
                        reports_db,
                        item.periodo,
                        enabled_periods,
                        apply,
                    )
                    .await
                }
                other => {
                    tracing::warn!(codigo = other, "Reporte no implementado todavía, omitiendo");
                    Ok(0)
                }
            };

            match res {
                Ok(_) => {
                    if apply {
                        let _ = ReportQueue::update_status(
                            pool,
                            control_db,
                            item.id,
                            "completed",
                            None,
                        )
                        .await;
                    }
                    completed += 1;
                }
                Err(e) => {
                    tracing::error!(
                        task_id = item.id,
                        error = %e,
                        "Fallo al procesar tarea de reporte"
                    );
                    if apply {
                        let _ = ReportQueue::update_status(
                            pool,
                            control_db,
                            item.id,
                            "failed",
                            Some(&e.to_string()),
                        )
                        .await;
                    }
                }
            }
        }

        Ok(completed)
    }
}
