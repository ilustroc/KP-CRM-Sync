#![allow(dead_code, unused_imports)]

mod audit;
mod cdc;
mod cli;
mod config;
mod database;
mod domain;
mod error;
mod metrics;
mod reconciliation;
mod reports;
mod sync;

use clap::Parser;
use cli::{Cli, Commands};
use config::{AppConfig, CdcProtocol};
use database::{DatabaseService, DbPools};
use domain::table::CrmTable;
use error::{Result, SyncAppError};
use reconciliation::ReconciliationEngine;
use reports::ReportExecutor;
use sync::{BootstrapEngine, SyncEngine};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = Cli::parse();

    // Inicializar sistema de logs
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&cli.log_level));

    if cli.log_format == cli::LogFormat::Json {
        tracing_subscriber::registry()
            .with(filter)
            .with(tracing_subscriber::fmt::layer().json())
            .init();
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(tracing_subscriber::fmt::layer().compact())
            .init();
    }

    // Cargar configuración
    let mut config = match AppConfig::load() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Error fatal cargando configuración: {}", e);
            return std::process::ExitCode::FAILURE;
        }
    };

    if let Err(e) = run_app(cli, &mut config).await {
        tracing::error!(error = %e, "Ejecución finalizada con error");
        std::process::ExitCode::FAILURE
    } else {
        std::process::ExitCode::SUCCESS
    }
}

async fn run_app(cli: Cli, config: &mut AppConfig) -> Result<()> {
    match cli.command {
        Commands::Doctor => {
            println!("\n=== DIAGNÓSTICO DEL SISTEMA KP CRM SYNC V3 ===");
            let pools = DbPools::init(config).await?;

            println!("\n--- 1. CONECTIVIDAD Y VERSIONES ---");
            let source_ver = DatabaseService::get_db_version(&pools.source, "Origen").await?;
            println!("  [OK] Origen (MariaDB Hostinger):   {}", source_ver);

            let target_ver = DatabaseService::get_db_version(&pools.target, "Destino").await?;
            println!("  [OK] Destino (MySQL 8.0 VPS):       {}", target_ver);

            println!(
                "\n--- 2. ESQUEMA RÉPLICA TRANSACCIONAL ({} | {:?}) ---",
                config.target_schema, config.protocol
            );
            for table in CrmTable::all_in_dependency_order() {
                if config.protocol == CdcProtocol::LegacyV2 && !table.is_pilot() {
                    continue;
                }
                let exists = DatabaseService::table_exists(
                    &pools.target,
                    &config.target_schema,
                    table.table_name(),
                )
                .await?;
                let status = if exists { "[OK]" } else { "[FALTA]" };
                println!(
                    "  {} Tabla réplica: {}.{}",
                    status,
                    config.target_schema,
                    table.table_name()
                );
            }
            if config.protocol == CdcProtocol::V3 {
                match DatabaseService::verify_replica_v3_schema(
                    &pools.target,
                    &config.target_schema,
                )
                .await
                {
                    Ok(()) => println!(
                        "  [OK] Auditoría de esquema CDC-16 (16 tablas / 195 columnas): sin deriva"
                    ),
                    Err(e) => println!("  [ALERTA] Deriva de esquema CDC-16: {}", e),
                }
            }

            println!("\n--- 3. CONTROL Y AUDITORÍA ({}) ---", config.control_db);
            let control_tables = [
                "crm_sync_cambios",
                "crm_sync_runs",
                "crm_sync_cdc_revisions",
                "crm_sync_reportes_pendientes",
                "crm_sync_locks",
                "crm_sync_state_local",
            ];
            for ct in &control_tables {
                let exists =
                    DatabaseService::table_exists(&pools.target, &config.control_db, ct).await?;
                let status = if exists { "[OK]" } else { "[FALTA]" };
                println!("  {} Tabla control: {}.{}", status, config.control_db, ct);
            }

            println!(
                "\n--- 4. REPORTES Y PROCEDIMIENTOS ({}) ---",
                config.reports_db
            );
            if config.execute_reports {
                let has_asignaciones = DatabaseService::table_exists(
                    &pools.target,
                    &config.reports_db,
                    "asignaciones",
                )
                .await?;
                println!(
                    "  {} Tabla reportes: {}.asignaciones",
                    if has_asignaciones { "[OK]" } else { "[FALTA]" },
                    config.reports_db
                );
            } else {
                println!(
                    "  [OMITIDO] Ejecución de reportes deshabilitada (KP_SYNC_EXECUTE_REPORTS=false). Esquema {} no requerido.",
                    config.reports_db
                );
            }

            println!("\n--- 5. ESTADO DE COLA CDC Y ÉPOCA EN ORIGEN ---");
            if config.protocol == CdcProtocol::V3 {
                let reader = cdc::MariaDbCdcV3Reader::new(pools.source.clone());
                match reader.get_state_v3().await {
                    Ok(state) => {
                        println!(
                            "  [OK] Estado CDC-16: captura activa = {}, época = {}, manifest = {}",
                            state.capture_active, state.epoch, state.manifest_sha256
                        );
                        match audit::AuditLogger::get_local_state_v3(
                            &pools.target,
                            &config.control_db,
                        )
                        .await
                        .unwrap_or(None)
                        {
                            Some((loc_ep, loc_manifest)) => {
                                if loc_ep == state.epoch && loc_manifest == state.manifest_sha256 {
                                    println!(
                                        "  [OK] Baseline VPS:  coincide exactamente ({})",
                                        loc_ep
                                    );
                                } else {
                                    println!(
                                        "  [ALERTA] Baseline VPS: DISCREPANCIA (local_epoch={}, origen_epoch={}, local_manifest={}, origen_manifest={})",
                                        loc_ep, state.epoch, loc_manifest, state.manifest_sha256
                                    );
                                }
                            }
                            None => println!(
                                "  [ALERTA] Baseline VPS: no inicializado aún en {}. Ejecute bootstrap.",
                                config.control_db
                            ),
                        }
                    }
                    Err(e) => println!("  [ALERTA] No se pudo leer crm_sync_state_v3: {}", e),
                }
                match reader.count_pending_v3().await {
                    Ok(cnt) => println!("  [OK] Pendientes dirty v3: {}", cnt),
                    Err(e) => println!("  [ALERTA] No se pudo leer crm_sync_dirty_v3: {}", e),
                }
            } else {
                let dirty_reader = cdc::MariaDbDirtyTableReader::new(pools.source.clone());
                match dirty_reader.get_state().await {
                    Ok(state) => {
                        println!(
                            "  [OK] Estado CDC:       captura activa = {}, época = {}",
                            state.capture_active, state.epoch
                        );
                        let local_epoch =
                            audit::AuditLogger::get_local_epoch(&pools.target, &config.control_db)
                                .await
                                .unwrap_or(None);
                        match local_epoch {
                            Some(loc_ep) => {
                                if loc_ep == state.epoch {
                                    println!(
                                        "  [OK] Época en VPS:     coincide exactamente ({})",
                                        loc_ep
                                    );
                                } else {
                                    println!(
                                        "  [ALERTA] Época en VPS: DISCREPANCIA (local: {}, origen: {})",
                                        loc_ep, state.epoch
                                    );
                                }
                            }
                            None => {
                                println!(
                                    "  [ALERTA] Época en VPS: no inicializada aún en {}. Ejecute bootstrap.",
                                    config.control_db
                                );
                            }
                        }
                    }
                    Err(e) => {
                        println!("  [ALERTA] No se pudo leer crm_sync_state en origen: {}", e)
                    }
                }

                match dirty_reader.count_pending().await {
                    Ok(cnt) => println!("  [OK] Pendientes dirty: {}", cnt),
                    Err(e) => println!("  [ALERTA] No se pudo leer crm_sync_dirty: {}", e),
                }
            }

            println!("\nDiagnóstico completado exitosamente.\n");
            Ok(())
        }

        Commands::Status => {
            let pools = DbPools::init(config).await?;
            let (pending_cdc, origin_state, local_epoch) = if config.protocol == CdcProtocol::V3 {
                let r = cdc::MariaDbCdcV3Reader::new(pools.source.clone());
                let cnt = r.count_pending_v3().await.unwrap_or(-1);
                let st = r
                    .get_state_v3()
                    .await
                    .ok()
                    .map(|s| (s.epoch, s.capture_active));
                let loc = audit::AuditLogger::get_local_state_v3(&pools.target, &config.control_db)
                    .await
                    .unwrap_or(None)
                    .map(|(e, _)| e);
                (cnt, st, loc)
            } else {
                let r = cdc::MariaDbDirtyTableReader::new(pools.source.clone());
                let cnt = r.count_pending().await.unwrap_or(-1);
                let st = r
                    .get_state()
                    .await
                    .ok()
                    .map(|s| (s.epoch, s.capture_active));
                let loc = audit::AuditLogger::get_local_epoch(&pools.target, &config.control_db)
                    .await
                    .unwrap_or(None);
                (cnt, st, loc)
            };

            let pending_reps =
                reports::ReportQueue::fetch_pending(&pools.target, &config.control_db, 100)
                    .await
                    .map(|v| v.len())
                    .unwrap_or(0);

            println!("\n=== ESTADO DEL SISTEMA KP CRM SYNC V3 ===");
            println!("  Protocolo:           {:?}", config.protocol);
            println!("  Entorno:             {}", config.environment);
            println!("  Origen autorizado:   {}", config.source_db_name);
            println!("  Esquema réplica:     {}", config.target_schema);
            println!("  Esquema control:     {}", config.control_db);
            println!("  Periodo activo:      {}", config.periodo_activo);
            if let Some((epoch, active)) = origin_state {
                println!(
                    "  Época en origen:     {} (captura: {})",
                    epoch,
                    if active { "activa" } else { "INACTIVA" }
                );
            }
            if let Some(loc_ep) = local_epoch {
                println!("  Época validada VPS:  {}", loc_ep);
            }
            println!("  Pendientes CDC:      {}", pending_cdc);
            println!("  Reportes pendientes: {}", pending_reps);
            println!("  Tablas autorizadas:  {:?}", config.enabled_tables);
            println!("==========================================\n");
            Ok(())
        }

        Commands::Sync(args) => {
            if args.apply {
                config.validate_for_apply()?;
            }

            let is_dry_run = !args.apply;
            if args.run_reports && config.execute_reports {
                config.validate_reports_command(!is_dry_run)?;
            }
            if is_dry_run {
                tracing::info!("MODO SIMULACIÓN ACTIVO (--dry-run). No se aplicarán escrituras en MySQL ni ACK en Hostinger.");
            }

            let pools = DbPools::init(config).await?;

            let tables_str = args
                .tables
                .unwrap_or_else(|| config.enabled_tables.join(","));
            let selected_tables: Vec<CrmTable> = tables_str
                .split(',')
                .filter_map(CrmTable::from_name)
                .collect();

            if selected_tables.is_empty() {
                return Err(SyncAppError::Config(error::ConfigError::InvalidValue {
                    key: "tables".into(),
                    message: "No se seleccionó ninguna tabla válida para sincronización".into(),
                }));
            }

            let batch_size = args.batch_size.unwrap_or(config.batch_size);
            let budget_secs = args.max_budget_secs.unwrap_or(config.max_budget_secs);

            let engine = SyncEngine::new(pools.source, pools.target, config.clone());
            let summary = engine
                .run_incremental_sync(
                    &selected_tables,
                    batch_size,
                    budget_secs,
                    args.run_reports,
                    is_dry_run,
                )
                .await?;

            println!("\n=== RESUMEN DE SINCRONIZACIÓN CDC ===");
            println!("  Run ID:              {}", summary.run_id);
            println!(
                "  Modo:                {}",
                if is_dry_run {
                    "SIMULACIÓN (dry-run)"
                } else {
                    "APPLY (escritura real)"
                }
            );
            println!("  Duración:            {} ms", summary.duracion_ms);
            println!("  Total leídos CDC:    {}", summary.total_leidos);
            println!("  Inserciones:         {}", summary.inserts);
            println!("  Actualizaciones:     {}", summary.updates);
            println!("  Eliminaciones:       {}", summary.deletes);
            println!("  Sin cambios (No-op): {}", summary.no_ops);
            println!("  Reportes procesados: {}", summary.reportes_procesados);
            println!("=====================================\n");

            Ok(())
        }

        Commands::Reconcile(args) => {
            if args.apply {
                config.validate_for_apply()?;
            }

            let is_dry_run = !args.apply;
            if is_dry_run {
                tracing::info!(
                    "MODO SIMULACIÓN RECONCILIACIÓN (--dry-run). No se modificarán datos."
                );
            }

            let pools = DbPools::init(config).await?;
            let has_explicit_tables = args.tables.is_some();
            let tables_str = args
                .tables
                .unwrap_or_else(|| config.enabled_tables.join(","));
            let selected_tables: Vec<CrmTable> = tables_str
                .split(',')
                .filter_map(CrmTable::from_name)
                .collect();

            let batch_size = args.batch_size.unwrap_or(config.batch_size);
            let engine = ReconciliationEngine::new(
                pools.source,
                pools.target,
                config.target_schema.clone(),
                config.control_db.clone(),
                config.source_db_name.clone(),
                config.periodo_activo,
            );

            println!("\n=== RESULTADOS DE RECONCILIACIÓN ===");
            if config.protocol == CdcProtocol::V3 && !has_explicit_tables {
                let stats_list = engine
                    .reconcile_manifest_v3(batch_size, args.allow_deletes, is_dry_run)
                    .await?;
                for stats in stats_list {
                    println!(
                        "  Tabla {:<22} | Origen: {:<7} | Destino: {:<7} | HashMatch: {:<5} | I: {:<4} | U: {:<4} | D: {:<4}",
                        stats.table_name,
                        stats.total_source,
                        stats.total_target,
                        stats.hashes_match,
                        stats.inserts,
                        stats.updates,
                        stats.deletes
                    );
                }
            } else {
                for table in selected_tables {
                    let stats = if config.protocol == CdcProtocol::V3 {
                        engine
                            .reconcile_table_v3(table, batch_size, args.allow_deletes, is_dry_run)
                            .await?
                    } else {
                        engine
                            .reconcile_table(table, batch_size, args.allow_deletes, is_dry_run)
                            .await?
                    };

                    println!(
                        "  Tabla {:<22} | Origen: {:<7} | Destino: {:<7} | Coinciden: {:<7} | Faltan (Inserts): {:<5} | Diferencias (Updates): {:<5} | Huérfanas (Deletes): {:<5}",
                        stats.table_name,
                        stats.total_source,
                        stats.total_target,
                        stats.matched,
                        stats.inserts,
                        stats.updates,
                        stats.deletes
                    );
                }
            }
            println!("====================================\n");

            Ok(())
        }

        Commands::Bootstrap(args) => {
            if args.apply {
                config.validate_for_apply()?;
            }

            let is_dry_run = !args.apply;
            if is_dry_run {
                tracing::info!(
                    "MODO SIMULACIÓN BOOTSTRAP (--dry-run). Se validará el snapshot pero no se publicará el baseline ni la época."
                );
            }

            let pools = DbPools::init(config).await?;
            let batch_size = args.batch_size.unwrap_or(config.batch_size);

            let engine = BootstrapEngine::new(pools.source, pools.target, config.clone());
            let summary = engine.run_bootstrap(batch_size, is_dry_run).await?;

            println!("\n=== RESUMEN DE BOOTSTRAP DE BASELINE ===");
            println!("  Run ID:              {}", summary.run_id);
            println!("  Época validada:      {}", summary.epoch);
            if !summary.manifest_sha256.is_empty() {
                println!("  Manifest SHA-256:    {}", summary.manifest_sha256);
            }
            println!(
                "  Modo:                {}",
                if is_dry_run {
                    "SIMULACIÓN (dry-run)"
                } else {
                    "APPLY (baseline publicado)"
                }
            );
            println!("  Duración:            {} ms", summary.duration_ms);
            if summary.table_counts.is_empty() {
                println!("  Usuarios:            {}", summary.users_count);
                println!("  Clientes Cuentas:    {}", summary.clientes_cuentas_count);
                println!("  Asignar Clientes:    {}", summary.asignar_clientes_count);
            } else {
                for (tbl, cnt) in &summary.table_counts {
                    println!("  Tabla {:<22}: {}", tbl, cnt);
                }
            }
            println!("  Total registros:     {}", summary.total_rows);
            println!("  Esquema réplica:     {}", config.target_schema);
            println!("  Esquema control:     {}", config.control_db);
            println!("========================================\n");

            Ok(())
        }

        Commands::Reports(args) => {
            if args.dry_run && args.apply {
                return Err(SyncAppError::Config(error::ConfigError::InvalidValue {
                    key: "reports".into(),
                    message: "--dry-run y --apply son mutuamente excluyentes".into(),
                }));
            }
            config.validate_reports_command(args.apply)?;

            let is_dry_run = !args.apply;
            let periodo = args.periodo.unwrap_or(config.periodo_activo);
            let target_pool = DbPools::init_target_only(config).await?;
            let lock_name = sync::lock::DistributedSyncLock::generate_lock_name(
                &config.source_db_name,
                &config.target_schema,
            );
            let run_id = uuid::Uuid::new_v4();
            let mut sync_lock = sync::lock::DistributedSyncLock::new(
                target_pool.clone(),
                config.control_db.clone(),
                lock_name,
                run_id,
            );
            sync_lock.acquire(60).await?;

            let res: Result<()> = async {
                if let Some(ref run_ids_csv) = args.run_id {
                    let run_ids: Vec<String> = run_ids_csv
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    let summary = ReportExecutor::refresh_incremental_for_run_ids(
                        &target_pool,
                        &config.target_schema,
                        &config.control_db,
                        &config.reports_db,
                        periodo,
                        &config.enabled_periods,
                        !is_dry_run,
                        &run_ids,
                    )
                    .await?;
                    println!(
                        "=== REPORTE INCREMENTAL NUEVO_GESTOR ({}) ===\n  Periodo: {}\n  Grupos evaluados: {}\n  Cambios detectados: {}\n  Excepciones: {}\n  Actualizados: {}\n  Resultado: {}\n",
                        summary.mode,
                        summary.periodo,
                        summary.grupos_evaluados,
                        summary.cambios_detectados,
                        summary.excepciones,
                        summary.actualizados,
                        summary.resultado
                    );
                } else {
                    let count = ReportExecutor::process_pending_reports_incremental(
                        &target_pool,
                        &config.target_schema,
                        &config.control_db,
                        &config.reports_db,
                        &config.enabled_periods,
                        true,
                        !is_dry_run,
                    )
                    .await?;
                    println!(
                        "=== COLA INCREMENTAL DE REPORTES ({}) ===\n  Tareas procesadas: {}\n  Esquema reportes:  {}\n",
                        if is_dry_run { "SIMULACIÓN" } else { "APPLY" },
                        count,
                        config.reports_db
                    );
                }
                Ok(())
            }
            .await;

            let unlock_res = sync_lock.release().await;
            res?;
            unlock_res?;
            Ok(())
        }
        Commands::BackfillUsersEmail(args) => {
            if args.dry_run && args.apply {
                return Err(SyncAppError::Config(error::ConfigError::InvalidValue {
                    key: "backfill-users-email".into(),
                    message: "--dry-run y --apply son mutuamente excluyentes".into(),
                }));
            }
            if args.apply {
                config.validate_for_apply()?;
            }
            let is_dry_run = !args.apply;
            let pools = DbPools::init(config).await?;
            let summary = sync::UsersEmailBackfill::run(
                &pools.source,
                &pools.target,
                config,
                args.batch_size,
                is_dry_run,
            )
            .await?;
            println!(
                "=== BACKFILL USERS.EMAIL ({}) ===\n  Escaneados origen: {}\n  Coincidentes réplica: {}\n  Actualizados: {}\n  Ya sincronizados: {}\n  Ausentes en réplica: {}\n  Correos NULL: {}\n  Lotes: {}\n  Duración: {} ms\n",
                if summary.dry_run { "SIMULACIÓN" } else { "APPLY" },
                summary.scanned_source,
                summary.matched_target,
                summary.updated,
                summary.already_synced,
                summary.missing_in_target,
                summary.null_emails,
                summary.batches,
                summary.elapsed_ms
            );
            Ok(())
        }
        Commands::AsignacionesV2(args) => {
            if args.dry_run && args.apply {
                return Err(SyncAppError::Config(error::ConfigError::InvalidValue {
                    key: "asignaciones-v2".into(),
                    message: "--dry-run y --apply son mutuamente excluyentes".into(),
                }));
            }
            config.validate_reports_command(args.apply)?;
            let is_dry_run = !args.apply;
            let active_period = reports::PeriodManager::current_period_lima();
            let periodo = args.periodo.unwrap_or(active_period);
            let target_pool = DbPools::init_target_only(config).await?;
            let summary = reports::AsignacionesV2Generator::run(
                &target_pool,
                &config.target_schema,
                &config.reports_db,
                periodo,
                active_period,
                is_dry_run,
            )
            .await?;
            println!(
                "=== GENERADOR ASIGNACIONES V2 ({}) ===\n  Periodo: {}\n  Registros: {}\n  Documentos únicos: {}\n  Cuentas apertura: {}\n  Capital total: {}\n  Pagos históricos (filas): {}\n  Pagos acumulados: {} (conciliado={})\n  Pagos vinculados/ambiguos/sin_corr/excl: {}/{}/{}/{}\n  Meta cero: {}\n  Meta distribuida: {} (asignado={} / objetivo={})\n  Tipificaciones desconocidas: {}\n  Diagnósticos: {}\n  Duración: {} ms\n",
                if summary.dry_run { "SIMULACIÓN" } else { "APPLY" },
                summary.periodo,
                summary.registros_asignacion,
                summary.documentos_unicos,
                summary.cuentas_apertura,
                summary.capital_total,
                summary.pagos_historicos_filas,
                summary.pagos_acumulado_total,
                summary.pagos_conciliados,
                summary.payment_stats.vinculados,
                summary.payment_stats.ambiguos,
                summary.payment_stats.sin_correspondencia,
                summary.payment_stats.cartera_excluida,
                summary.registros_meta_cero,
                summary.registros_meta_distribuida,
                summary.suma_metas_asignadas,
                summary.suma_objetivos_grupos,
                summary.tipificaciones_desconocidas,
                summary.diagnostics.len(),
                summary.elapsed_ms
            );
            Ok(())
        }
        Commands::BackfillHistoricalPq(args) => {
            if args.dry_run && args.apply {
                return Err(SyncAppError::Config(error::ConfigError::InvalidValue {
                    key: "backfill-historical-pq".into(),
                    message: "--dry-run y --apply son mutuamente excluyentes".into(),
                }));
            }
            config.validate_reports_command(args.apply)?;
            let is_dry_run = !args.apply;
            let target_pool = DbPools::init_target_only(config).await?;
            let summary =
                reports::AsignacionesV2Generator::backfill_historical_powerquery_metadata(
                    &target_pool,
                    &config.target_schema,
                    &config.reports_db,
                    args.periodo,
                    is_dry_run,
                )
                .await?;
            println!(
                "=== BACKFILL HISTÓRICO POWER QUERY ({}) ===\n  Periodo: {}\n  Registros históricos (solo lectura): {}\n  Pagos desde asignaciones_pagos_historicos: {}\n  Pagos recuperados desde fotografía física: {}\n  Suma columnas visibles PQ: {}\n  Suma ACUM_PAGO histórico: {}\n  Conciliado: {}\n",
                if summary.dry_run { "SIMULACIÓN" } else { "APPLY" },
                summary.periodo,
                summary.registros,
                summary.pagos_desde_historicos,
                summary.pagos_desde_fotografia_fisica,
                summary.suma_visibles,
                summary.suma_acum_pago_historico,
                summary.conciliado
            );
            Ok(())
        }
    }
}
