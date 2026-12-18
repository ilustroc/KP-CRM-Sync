use crate::error::{DatabaseError, ReportError, Result};
use crate::reports::asignaciones_v2::{
    load_canal_catalog, normalize_label, resolve_canal_and_t_canal, AsignacionesV2Generator,
    IncrementalMetaGroup, TCanal,
};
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
    /// Verifica si el periodo activo está publicado en `asignaciones` y cuenta con
    /// su tabla dinámica de exclusiones `asignaciones_excluidas_<YYYYMM>`.
    pub async fn is_current_period_published(
        pool: &MySqlPool,
        reports_db: &str,
        active_period: u32,
    ) -> Result<bool> {
        if !PeriodManager::is_valid_yyyymm(active_period) {
            return Ok(false);
        }
        let excluidas_table = PeriodManager::exclusions_table_name(active_period);
        let has_excluidas: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND ENGINE = 'InnoDB' LIMIT 1",
        )
        .bind(reports_db)
        .bind(&excluidas_table)
        .fetch_optional(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("information_schema.TABLES({reports_db}.{excluidas_table})"),
            source: e,
        })?;
        if has_excluidas.is_none() {
            return Ok(false);
        }

        let sql_asig = format!(
            "SELECT 1 FROM `{}`.`asignaciones` WHERE PERIODO = ? LIMIT 1",
            reports_db
        );
        let has_asig: Option<i32> = sqlx::query_scalar(&sql_asig)
            .bind(active_period)
            .fetch_optional(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones"),
                source: e,
            })?;

        Ok(has_asig.is_some())
    }

    /// Ejecuta el refresco incremental de NUEVO_GESTOR para un conjunto acotado de grupos
    /// `DOCUMENTO + ENTIDAD + COSECHA` mediante `sp_refresh_nuevo_gestor_incremental`
    /// validando el periodo vigente en `America/Lima`.
    pub async fn refresh_nuevo_gestor_incremental(
        pool: &MySqlPool,
        reports_db: &str,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
        execution_run_id: &str,
        groups: &[AffectedClientGroup],
    ) -> Result<IncrementalReportSummary> {
        Self::refresh_nuevo_gestor_incremental_with_active_period(
            pool,
            reports_db,
            periodo,
            enabled_periods,
            apply,
            execution_run_id,
            groups,
            PeriodManager::current_period_lima(),
        )
        .await
    }

    /// Variante explícita con `active_period_lima` inyectable para validar transiciones de mes
    /// (por ejemplo `202612 -> 202701`) de forma determinista en pruebas.
    #[allow(clippy::too_many_arguments)]
    pub async fn refresh_nuevo_gestor_incremental_with_active_period(
        pool: &MySqlPool,
        reports_db: &str,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
        execution_run_id: &str,
        groups: &[AffectedClientGroup],
        active_period_lima: u32,
    ) -> Result<IncrementalReportSummary> {
        if !PeriodManager::is_valid_yyyymm(periodo) {
            return Err(ReportError::UnauthorizedPeriod(periodo).into());
        }
        if PeriodManager::is_historical(periodo, active_period_lima) {
            return Err(ReportError::HistoricalPeriodBlocked {
                period: periodo,
                current_period: active_period_lima,
            }
            .into());
        }
        if periodo != active_period_lima
            || !PeriodManager::is_period_enabled(periodo, enabled_periods)
        {
            return Err(ReportError::UnauthorizedPeriod(periodo).into());
        }

        let apply_param: i32 = if apply { 1 } else { 0 };
        let groups_json =
            serde_json::to_string(groups).map_err(|e| ReportError::ProcedureExecutionFailed {
                procedure: format!("{}.sp_refresh_nuevo_gestor_incremental", reports_db),
                source: sqlx::Error::Protocol(format!("JSON serialize failed: {e}")),
            })?;

        let call_sql = format!(
            "CALL `{}`.`sp_refresh_nuevo_gestor_incremental`(?, ?, ?, ?)",
            reports_db
        );

        tracing::info!(
            reports_db = reports_db,
            periodo = periodo,
            apply = apply,
            grupos = groups.len(),
            "Ejecutando sp_refresh_nuevo_gestor_incremental..."
        );

        let rows = sqlx::query(&call_sql)
            .bind(periodo)
            .bind(apply_param)
            .bind(execution_run_id)
            .bind(&groups_json)
            .fetch_all(pool)
            .await
            .map_err(|e| ReportError::ProcedureExecutionFailed {
                procedure: format!("{}.sp_refresh_nuevo_gestor_incremental", reports_db),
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
                procedure: format!("{}.sp_refresh_nuevo_gestor_incremental", reports_db),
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
            "sp_refresh_nuevo_gestor_incremental completado"
        );

        // Punto determinista de inyección de fallos exclusivo para pruebas (deshabilitado en release):
        // simula caída inmediata tras actualizar NUEVO_GESTOR y antes de registrar la cola de metas.
        #[cfg(feature = "test-fault-injection")]
        if apply
            && std::env::var("KP_TEST_FAIL_AFTER_GESTOR_BEFORE_META_QUEUE")
                .ok()
                .as_deref()
                == Some("1")
        {
            return Err(ReportError::ExecutionFailed(
                "INJECTED_FAULT: interrupción tras actualizar NUEVO_GESTOR y antes de registrar cola de metas"
                    .into(),
            )
            .into());
        }

        // Integración efectiva de recálculo incremental de metas (RUST-PROD-03/05):
        // - Actualiza consistentemente CANAL y T_CANAL en reasignaciones entre canales
        //   (OUT <-> KP INVEST <-> JUDICIAL), preservando GESTOR_ASIGNADO.
        // - Detecta automáticamente cualquier desincronización entre `asignaciones` y
        //   `asignaciones_metas_distribucion` (recuperación incluso ante caída previa al
        //   registro en `asignaciones_metas_recalc_pendientes`).
        if apply {
            Self::recalculate_metas_after_incremental_refresh(
                pool,
                reports_db,
                summary.periodo,
                active_period_lima,
                &summary.execution_id,
            )
            .await?;
        }

        Ok(summary)
    }

    /// Actualiza `CANAL`/`T_CANAL` tras cambios de `NUEVO_GESTOR`, encola en
    /// `asignaciones_metas_recalc_pendientes` ambos grupos (anterior con su canal original y
    /// nuevo con su canal vigente), drena cualquier grupo pendiente de corridas interrumpidas
    /// previas y marca `done` únicamente tras el COMMIT exitoso de `recalculate_metas_for_groups`.
    async fn recalculate_metas_after_incremental_refresh(
        pool: &MySqlPool,
        reports_db: &str,
        periodo: u32,
        active_period_lima: u32,
        execution_id: &str,
    ) -> Result<()> {
        let has_rules_table: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones_metas_reglas'",
        )
        .bind(reports_db)
        .fetch_one(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_metas_reglas check"),
            source: e,
        })?;

        if has_rules_table == 0 {
            return Ok(());
        }

        let active_rules: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM `{reports_db}`.`asignaciones_metas_reglas` \
             WHERE PERIODO = ? AND ACTIVO = 1"
        ))
        .bind(periodo)
        .fetch_one(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_metas_reglas count"),
            source: e,
        })?;

        if active_rules == 0 {
            return Ok(());
        }

        let has_pending_tbl: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones_metas_recalc_pendientes'",
        )
        .bind(reports_db)
        .fetch_one(pool)
        .await
        .unwrap_or(0);

        let changed_rows = sqlx::query(&format!(
            "SELECT l.reporte_id, l.gestor_anterior, l.gestor_nuevo, \
                    COALESCE(a.COSECHA, '') AS cosecha \
             FROM `{reports_db}`.`asignaciones_log_gestores` l \
             INNER JOIN `{reports_db}`.`asignaciones` a \
                 ON a.ID = l.reporte_id AND a.PERIODO = l.periodo \
             WHERE l.run_id = ? AND l.periodo = ?"
        ))
        .bind(execution_id)
        .bind(periodo)
        .fetch_all(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_log_gestores meta recalc"),
            source: e,
        })?;

        let canal_catalog = load_canal_catalog(pool, reports_db, periodo).await?;
        let mut meta_groups: Vec<IncrementalMetaGroup> = Vec::with_capacity(changed_rows.len() * 2);

        for r in changed_rows {
            let reporte_id: u64 = r.get("reporte_id");
            let g_prev: Option<String> = r.try_get("gestor_anterior").ok().flatten();
            let g_new: Option<String> = r.try_get("gestor_nuevo").ok().flatten();
            let cosecha: String = r.get("cosecha");

            // 1. Actualizar consistentemente CANAL y T_CANAL vigentes según `gestor_nuevo`
            //    usando el catálogo mantenible (`asignaciones_catalogo_canales` + `asignaciones_asesores_elegibles`)
            //    y preservando GESTOR_ASIGNADO intacto como fotografía de apertura.
            if let Some(next) = g_new.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let (new_canal, new_t_canal) = resolve_canal_and_t_canal(next, &canal_catalog);
                sqlx::query(&format!(
                    "UPDATE `{reports_db}`.`asignaciones` \
                     SET CANAL = ?, T_CANAL = ? \
                     WHERE ID = ? AND PERIODO = ?"
                ))
                .bind(new_canal)
                .bind(new_t_canal.as_str())
                .bind(reporte_id)
                .bind(periodo)
                .execute(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones update canal/t_canal"),
                    source: e,
                })?;

                let cos_new = if new_t_canal == TCanal::Out {
                    Some(cosecha.clone())
                } else {
                    None
                };
                meta_groups.push(IncrementalMetaGroup {
                    t_canal: new_t_canal,
                    nuevo_gestor: next.to_string(),
                    cosecha: cos_new,
                });
            }

            // 2. Construir el grupo anterior usando su PROPIO T_CANAL (crítico en reasignaciones entre canales)
            if let Some(prev) = g_prev.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let (_, prev_t_canal) = resolve_canal_and_t_canal(prev, &canal_catalog);
                let cos_prev = if prev_t_canal == TCanal::Out {
                    Some(cosecha)
                } else {
                    None
                };
                meta_groups.push(IncrementalMetaGroup {
                    t_canal: prev_t_canal,
                    nuevo_gestor: prev.to_string(),
                    cosecha: cos_prev,
                });
            }
        }

        // 2b. Detección automática de desincronización ("drift reconciliation") entre
        //     `asignaciones` y `asignaciones_metas_distribucion`: garantiza recuperación
        //     incluso si el proceso fue interrumpido justo después de actualizar NUEVO_GESTOR
        //     y ANTES de actualizar CANAL/T_CANAL o registrar `asignaciones_metas_recalc_pendientes`.
        let has_dist_tbl: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones_metas_distribucion'",
        )
        .bind(reports_db)
        .fetch_one(pool)
        .await
        .unwrap_or(0);

        if has_dist_tbl > 0 {
            let drift_rows = sqlx::query(&format!(
                "SELECT a.ID AS reporte_id, \
                        COALESCE(NULLIF(TRIM(a.NUEVO_GESTOR), ''), a.GESTOR_ASIGNADO) AS gestor_vigente, \
                        COALESCE(a.COSECHA, '') AS cosecha, \
                        COALESCE(a.CANAL, '') AS cur_canal, \
                        COALESCE(a.T_CANAL, '') AS cur_t_canal, \
                        d.T_CANAL AS dist_t_canal, \
                        d.NUEVO_GESTOR AS dist_gestor, \
                        COALESCE(d.COSECHA, '') AS dist_cosecha \
                 FROM `{reports_db}`.`asignaciones` a \
                 INNER JOIN `{reports_db}`.`asignaciones_metas_distribucion` d \
                     ON d.PERIODO = a.PERIODO AND d.REPORTE_ID = a.ID \
                 WHERE a.PERIODO = ? \
                   AND ( \
                       UPPER(TRIM(COALESCE(NULLIF(TRIM(a.NUEVO_GESTOR), ''), a.GESTOR_ASIGNADO))) <> UPPER(TRIM(d.NUEVO_GESTOR)) \
                       OR UPPER(TRIM(COALESCE(a.T_CANAL, ''))) <> UPPER(TRIM(d.T_CANAL)) \
                   )"
            ))
            .bind(periodo)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones meta drift check"),
                source: e,
            })?;

            for dr in drift_rows {
                let rid: u64 = dr.get("reporte_id");
                let g_vig: String = dr.get("gestor_vigente");
                let cosecha: String = dr.get("cosecha");
                let cur_canal: String = dr.get("cur_canal");
                let cur_tc: String = dr.get("cur_t_canal");
                let dist_tc_s: String = dr.get("dist_t_canal");
                let dist_g: String = dr.get("dist_gestor");
                let dist_cos: String = dr.get("dist_cosecha");

                let (expected_canal, expected_t_canal) =
                    resolve_canal_and_t_canal(&g_vig, &canal_catalog);
                if cur_canal.trim().to_ascii_uppercase() != expected_canal
                    || cur_tc.trim().to_ascii_uppercase() != expected_t_canal.as_str()
                {
                    sqlx::query(&format!(
                        "UPDATE `{reports_db}`.`asignaciones` \
                         SET CANAL = ?, T_CANAL = ? \
                         WHERE ID = ? AND PERIODO = ?"
                    ))
                    .bind(expected_canal)
                    .bind(expected_t_canal.as_str())
                    .bind(rid)
                    .bind(periodo)
                    .execute(pool)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones drift update canal/t_canal"),
                        source: e,
                    })?;
                }

                // Grupo nuevo (vigente)
                meta_groups.push(IncrementalMetaGroup {
                    t_canal: expected_t_canal,
                    nuevo_gestor: g_vig,
                    cosecha: if expected_t_canal == TCanal::Out {
                        Some(cosecha)
                    } else {
                        None
                    },
                });
                // Grupo anterior (el que todavía figura en `asignaciones_metas_distribucion`)
                let prev_tc = TCanal::parse(&dist_tc_s)
                    .unwrap_or_else(|| resolve_canal_and_t_canal(&dist_g, &canal_catalog).1);
                meta_groups.push(IncrementalMetaGroup {
                    t_canal: prev_tc,
                    nuevo_gestor: dist_g,
                    cosecha: if prev_tc == TCanal::Out {
                        Some(dist_cos)
                    } else {
                        None
                    },
                });
            }
        }

        // 3. Persistir grupos en cola duradera y drenar cualquier pendiente previo interrumpido
        if has_pending_tbl > 0 {
            for g in &meta_groups {
                let c_key = g
                    .cosecha
                    .as_deref()
                    .map(normalize_label)
                    .unwrap_or_default();
                sqlx::query(&format!(
                    "INSERT INTO `{reports_db}`.`asignaciones_metas_recalc_pendientes` \
                     (PERIODO, T_CANAL, NUEVO_GESTOR, COSECHA_KEY, ESTADO, RUN_ID) \
                     VALUES (?, ?, ?, ?, 'pending', ?) \
                     ON DUPLICATE KEY UPDATE ESTADO = 'pending', RUN_ID = VALUES(RUN_ID)"
                ))
                .bind(periodo)
                .bind(g.t_canal.as_str())
                .bind(normalize_label(&g.nuevo_gestor))
                .bind(&c_key)
                .bind(execution_id)
                .execute(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_metas_recalc_pendientes enqueue"),
                    source: e,
                })?;
            }

            let pending_rows = sqlx::query(&format!(
                "SELECT T_CANAL, NUEVO_GESTOR, COSECHA_KEY \
                 FROM `{reports_db}`.`asignaciones_metas_recalc_pendientes` \
                 WHERE PERIODO = ? AND ESTADO = 'pending'"
            ))
            .bind(periodo)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones_metas_recalc_pendientes read"),
                source: e,
            })?;

            meta_groups.clear();
            for pr in pending_rows {
                let tc_s: String = pr.get("T_CANAL");
                let ng: String = pr.get("NUEVO_GESTOR");
                let ck: String = pr.get("COSECHA_KEY");
                if let Some(tc) = TCanal::parse(&tc_s) {
                    meta_groups.push(IncrementalMetaGroup {
                        t_canal: tc,
                        nuevo_gestor: ng,
                        cosecha: if ck.is_empty() { None } else { Some(ck) },
                    });
                }
            }
        }

        if meta_groups.is_empty() {
            return Ok(());
        }

        let (updated, diagnostics) = AsignacionesV2Generator::recalculate_metas_for_groups(
            pool,
            reports_db,
            periodo,
            active_period_lima,
            &meta_groups,
            false,
        )
        .await?;

        if has_pending_tbl > 0 {
            for g in &meta_groups {
                let c_key = g
                    .cosecha
                    .as_deref()
                    .map(normalize_label)
                    .unwrap_or_default();
                sqlx::query(&format!(
                    "UPDATE `{reports_db}`.`asignaciones_metas_recalc_pendientes` \
                     SET ESTADO = 'done' \
                     WHERE PERIODO = ? AND T_CANAL = ? AND NUEVO_GESTOR = ? AND COSECHA_KEY = ?"
                ))
                .bind(periodo)
                .bind(g.t_canal.as_str())
                .bind(normalize_label(&g.nuevo_gestor))
                .bind(&c_key)
                .execute(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_metas_recalc_pendientes mark done"),
                    source: e,
                })?;
            }
        }

        tracing::info!(
            periodo = periodo,
            execution_id = %execution_id,
            groups_requested = meta_groups.len(),
            rows_recalculated = updated,
            diagnostics_count = diagnostics.len(),
            "Recálculo incremental de metas aplicado tras refresh de NUEVO_GESTOR"
        );
        Ok(())
    }

    /// Resuelve cambios desde `crm_sync_cambios` para `run_ids` dados y ejecuta
    /// `sp_refresh_nuevo_gestor_incremental` sin consultar la cartera completa.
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
        Self::refresh_incremental_for_run_ids_with_active_period(
            pool,
            target_schema,
            control_db,
            reports_db,
            periodo,
            enabled_periods,
            apply,
            run_ids,
            PeriodManager::current_period_lima(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn refresh_incremental_for_run_ids_with_active_period(
        pool: &MySqlPool,
        target_schema: &str,
        control_db: &str,
        reports_db: &str,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
        run_ids: &[String],
        active_period_lima: u32,
    ) -> Result<IncrementalReportSummary> {
        let groups = IncrementalReportResolver::resolve_affected_groups_for_runs(
            pool,
            control_db,
            target_schema,
            run_ids,
        )
        .await?;
        let exec_id = Uuid::new_v4().to_string();
        let summary = Self::refresh_nuevo_gestor_incremental_with_active_period(
            pool,
            reports_db,
            periodo,
            enabled_periods,
            apply,
            &exec_id,
            &groups,
            active_period_lima,
        )
        .await?;

        // Actualización incremental de pagos CDC (`tabla = 'pagos'`) solo para documentos afectados
        if apply && !run_ids.is_empty() {
            let pay_docs =
                Self::resolve_affected_payment_docs_for_runs(pool, control_db, run_ids).await?;
            if !pay_docs.is_empty() {
                let updated_pay = AsignacionesV2Generator::refresh_incremental_payments(
                    pool,
                    target_schema,
                    reports_db,
                    periodo,
                    active_period_lima,
                    &pay_docs,
                )
                .await?;
                tracing::info!(
                    periodo = periodo,
                    docs = pay_docs.len(),
                    reportes_actualizados = updated_pay,
                    "Actualización incremental de pagos CDC aplicada"
                );
            }
        }

        Ok(summary)
    }

    async fn resolve_affected_payment_docs_for_runs(
        pool: &MySqlPool,
        control_db: &str,
        run_ids: &[String],
    ) -> Result<Vec<String>> {
        if run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = vec!["?"; run_ids.len()].join(", ");
        let sql = format!(
            "SELECT alcance_anterior, alcance_nuevo \
             FROM `{control_db}`.`crm_sync_cambios` \
             WHERE tabla = 'pagos' AND run_id IN ({placeholders})"
        );
        let mut q = sqlx::query(&sql);
        for rid in run_ids {
            q = q.bind(rid);
        }
        let rows = q
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{control_db}.crm_sync_cambios pagos"),
                source: e,
            })?;

        let mut docs = std::collections::BTreeSet::new();
        for r in rows {
            for col in ["alcance_anterior", "alcance_nuevo"] {
                let raw: Option<String> = r.try_get(col).ok().flatten();
                if let Some(s) = raw {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&s) {
                        if let Some(nd) = val
                            .get("numdoc")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|v| !v.is_empty())
                        {
                            docs.insert(nd.to_string());
                        }
                    }
                }
            }
        }
        Ok(docs.into_iter().collect())
    }

    /// Procesa las tareas pendientes de `crm_sync_reportes_pendientes` de manera incremental,
    /// determinando el periodo activo según `America/Lima`.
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
        Self::process_pending_reports_incremental_with_active_period(
            pool,
            target_schema,
            control_db,
            reports_db,
            enabled_periods,
            execute_reports,
            apply,
            PeriodManager::current_period_lima(),
        )
        .await
    }

    /// Procesa tareas pendientes usando un `active_period_lima` explícito:
    /// - Si el periodo actual aún no está publicado (`asignaciones` o `asignaciones_excluidas_<YYYYMM>` ausentes),
    ///   preserva toda la cola sin recuperar ni modificar otros periodos.
    /// - Impide modificar periodos históricos (`periodo < active_period_lima`).
    /// - Si existen excepciones, aplica los cambios válidos y persiste las excepciones en `deferred`
    ///   para revisión y reintento continuo sin perder tareas.
    #[allow(clippy::too_many_arguments)]
    pub async fn process_pending_reports_incremental_with_active_period(
        pool: &MySqlPool,
        target_schema: &str,
        control_db: &str,
        reports_db: &str,
        enabled_periods: &[u32],
        execute_reports: bool,
        apply: bool,
        active_period_lima: u32,
    ) -> Result<usize> {
        if !execute_reports {
            let pending =
                ReportQueue::fetch_pending_incremental(pool, control_db, 5000, false).await?;
            tracing::info!(
                total = pending.len(),
                "Ejecución de reportes deshabilitada (KP_SYNC_EXECUTE_REPORTS=false). Tareas preservadas."
            );
            return Ok(0);
        }

        // Si el periodo activo aún no está publicado, preservar la cola intacta sin tocar otros periodos
        if !Self::is_current_period_published(pool, reports_db, active_period_lima).await? {
            tracing::warn!(
                periodo = active_period_lima,
                reports_db = reports_db,
                "Periodo actual aún no está publicado o falta su tabla de exclusiones; cola preservada sin modificar otros periodos"
            );
            return Ok(0);
        }

        let pending = ReportQueue::fetch_pending_incremental(pool, control_db, 5000, apply).await?;
        if pending.is_empty() {
            tracing::debug!("No hay reportes incrementales pendientes en la cola");
            return Ok(0);
        }

        // Agrupar por (periodo, is_deferred): `false` (pending/failed) siempre se ejecuta primero
        // y aislado de `true` (deferred) para que excepciones persistentes en tareas diferidas
        // jamás contaminen ni bloqueen el avance de nuevas tareas pendientes.
        let mut by_period_and_lane: BTreeMap<
            (u32, bool),
            Vec<crate::reports::queue::PendingReportItem>,
        > = BTreeMap::new();
        let mut historical_ids = Vec::new();
        let mut unauthorized_ids = Vec::new();
        for item in pending {
            if PeriodManager::is_historical(item.periodo, active_period_lima) {
                tracing::warn!(
                    task_id = item.id,
                    periodo = item.periodo,
                    active_period = active_period_lima,
                    "Periodo histórico bloqueado: se omite modificación sobre asignaciones"
                );
                historical_ids.push(item.id);
                continue;
            }
            if item.periodo != active_period_lima
                || !PeriodManager::is_period_enabled(item.periodo, enabled_periods)
            {
                unauthorized_ids.push(item.id);
                continue;
            }
            let is_deferred = item.estado == "deferred";
            match item.reporte_codigo.as_str() {
                "sp_refresh_nuevo_gestor"
                | "sp_refresh_nuevo_gestor_incremental"
                | "asignaciones" => {
                    by_period_and_lane
                        .entry((item.periodo, is_deferred))
                        .or_default()
                        .push(item);
                }
                other => {
                    tracing::warn!(codigo = other, "Reporte no implementado todavía, omitiendo");
                }
            }
        }

        if apply && !historical_ids.is_empty() {
            ReportQueue::mark_batch_status(
                pool,
                control_db,
                &historical_ids,
                "period_not_enabled",
                Some(&format!(
                    "Periodo histórico bloqueado (periodo vigente en America/Lima: {})",
                    active_period_lima
                )),
            )
            .await?;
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
        for ((periodo, is_deferred_lane), items) in by_period_and_lane {
            let ids: Vec<u64> = items.iter().map(|i| i.id).collect();
            let run_ids: Vec<String> = items.iter().map(|i| i.run_id.clone()).collect();

            if apply {
                ReportQueue::mark_batch_status(pool, control_db, &ids, "in_progress", None).await?;
            }

            match Self::refresh_incremental_for_run_ids_with_active_period(
                pool,
                target_schema,
                control_db,
                reports_db,
                periodo,
                enabled_periods,
                apply,
                &run_ids,
                active_period_lima,
            )
            .await
            {
                Ok(summary) => {
                    if summary.excepciones > 0 {
                        if apply {
                            let msg = format!(
                                "Aplicados {} cambios válidos con {} excepciones pendientes de revisión",
                                summary.actualizados, summary.excepciones
                            );
                            let metadata = serde_json::json!({
                                "estado_revision": "pendiente_revision",
                                "execution_id": summary.execution_id,
                                "periodo": summary.periodo,
                                "actualizados": summary.actualizados,
                                "excepciones_count": summary.excepciones,
                                "excepciones": summary.excepciones_json,
                            });
                            ReportQueue::mark_batch_deferred_with_exceptions(
                                pool, control_db, &ids, &msg, &metadata,
                            )
                            .await?;
                        } else {
                            completed_count += ids.len();
                        }
                    } else {
                        if apply {
                            ReportQueue::mark_batch_status(
                                pool,
                                control_db,
                                &ids,
                                "completed",
                                None,
                            )
                            .await?;
                        }
                        completed_count += ids.len();
                    }
                }
                Err(e) => {
                    tracing::error!(
                        periodo = periodo,
                        is_deferred_lane = is_deferred_lane,
                        tasks = ids.len(),
                        error = %e,
                        "Fallo en refresco incremental de reportes"
                    );
                    if apply {
                        let fallback_estado = if is_deferred_lane {
                            "deferred"
                        } else {
                            "failed"
                        };
                        let _ = ReportQueue::mark_batch_status(
                            pool,
                            control_db,
                            &ids,
                            fallback_estado,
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

    /// Ejecuta el refresco completo de gestores `sp_refresh_nuevo_gestor` (ruta legacy / Full).
    pub async fn refresh_nuevo_gestor(
        pool: &MySqlPool,
        reports_db: &str,
        periodo: u32,
        enabled_periods: &[u32],
        apply: bool,
    ) -> Result<u64> {
        let active_period_lima = PeriodManager::current_period_lima();
        if !PeriodManager::is_valid_yyyymm(periodo) {
            return Err(ReportError::UnauthorizedPeriod(periodo).into());
        }
        if PeriodManager::is_historical(periodo, active_period_lima) {
            return Err(ReportError::HistoricalPeriodBlocked {
                period: periodo,
                current_period: active_period_lima,
            }
            .into());
        }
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

    /// Procesa las tareas pendientes en la cola persistente de reportes (ruta legacy / Full).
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

        let active_period_lima = PeriodManager::current_period_lima();
        tracing::info!(
            total = pending.len(),
            "Procesando tareas pendientes en cola de reportes..."
        );

        let mut completed = 0;

        for item in pending {
            if PeriodManager::is_historical(item.periodo, active_period_lima)
                || !PeriodManager::is_period_enabled(item.periodo, enabled_periods)
            {
                tracing::warn!(
                    periodo = item.periodo,
                    active_period = active_period_lima,
                    "Periodo histórico o no habilitado para actualización, omitiendo modificación"
                );
                if apply {
                    let _ = ReportQueue::update_status(
                        pool,
                        control_db,
                        item.id,
                        "period_not_enabled",
                        Some("Periodo histórico o no habilitado en configuración"),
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
