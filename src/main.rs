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
use config::AppConfig;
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
                "\n--- 2. ESQUEMA RÉPLICA TRANSACCIONAL ({}) ---",
                config.target_schema
            );
            for table in CrmTable::all_in_dependency_order() {
                if !table.is_pilot() {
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
                Err(e) => println!("  [ALERTA] No se pudo leer crm_sync_state en origen: {}", e),
            }

            match dirty_reader.count_pending().await {
                Ok(cnt) => println!("  [OK] Pendientes dirty: {}", cnt),
                Err(e) => println!("  [ALERTA] No se pudo leer crm_sync_dirty: {}", e),
            }

            println!("\nDiagnóstico completado exitosamente.\n");
            Ok(())
        }

        Commands::Status => {
            let pools = DbPools::init(config).await?;
            let dirty_reader = cdc::MariaDbDirtyTableReader::new(pools.source.clone());
            let pending_cdc = dirty_reader.count_pending().await.unwrap_or(-1);
            let state_opt = dirty_reader.get_state().await.ok();
            let local_epoch =
                audit::AuditLogger::get_local_epoch(&pools.target, &config.control_db)
                    .await
                    .unwrap_or(None);

            let pending_reps =
                reports::ReportQueue::fetch_pending(&pools.target, &config.control_db, 100)
                    .await
                    .map(|v| v.len())
                    .unwrap_or(0);

            println!("\n=== ESTADO DEL SISTEMA KP CRM SYNC V3 ===");
            println!("  Entorno:             {}", config.environment);
            println!("  Origen autorizado:   {}", config.source_db_name);
            println!("  Esquema réplica:     {}", config.target_schema);
            println!("  Esquema control:     {}", config.control_db);
            println!("  Periodo activo:      {}", config.periodo_activo);
            if let Some(st) = state_opt {
                println!(
                    "  Época en origen:     {} (captura: {})",
                    st.epoch,
                    if st.capture_active {
                        "activa"
                    } else {
                        "INACTIVA"
                    }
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
            for table in selected_tables {
                let stats = engine
                    .reconcile_table(table, batch_size, args.allow_deletes, is_dry_run)
                    .await?;

                println!(
                    "  Tabla {:<20} | Origen: {:<7} | Destino: {:<7} | Coinciden: {:<7} | Faltan (Inserts): {:<5} | Diferencias (Updates): {:<5} | Huérfanas (Deletes): {:<5}",
                    stats.table_name,
                    stats.total_source,
                    stats.total_target,
                    stats.matched,
                    stats.inserts,
                    stats.updates,
                    stats.deletes
                );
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
            println!(
                "  Modo:                {}",
                if is_dry_run {
                    "SIMULACIÓN (dry-run)"
                } else {
                    "APPLY (baseline publicado)"
                }
            );
            println!("  Duración:            {} ms", summary.duration_ms);
            println!("  Usuarios:            {}", summary.users_count);
            println!("  Clientes Cuentas:    {}", summary.clientes_cuentas_count);
            println!("  Asignar Clientes:    {}", summary.asignar_clientes_count);
            println!("  Total registros:     {}", summary.total_rows);
            println!("  Esquema réplica:     {}", config.target_schema);
            println!("  Esquema control:     {}", config.control_db);
            println!("========================================\n");

            Ok(())
        }
    }
}
