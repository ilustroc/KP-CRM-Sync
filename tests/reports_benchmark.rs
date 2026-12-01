//! Benchmark aislado de actualización incremental de NUEVO_GESTOR (1, 10, 100, 500, 1000 clientes afectados)
//! sobre una cartera sintética de 10,000 clientes en laboratorio Docker.

use kp_crm_sync::audit::AuditLogger;
use kp_crm_sync::cdc::consumer::MariaDbCdcV3Reader;
use kp_crm_sync::config::{AppConfig, CdcProtocol};
use kp_crm_sync::database::DbPools;
use kp_crm_sync::domain::manifest::ManifestV3;
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::reports::{IncrementalReportResolver, PeriodManager, ReportExecutor};
use kp_crm_sync::sync::SyncEngine;
use sqlx::{MySqlPool, Row};
use std::time::Instant;

fn bench_cfg() -> AppConfig {
    let source_url = std::env::var("KP_CDC16_SOURCE_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_source:source_secret_pass@127.0.0.1:13306/kp_crm_cdc16_testing".into()
    });
    let target_url = std::env::var("KP_CDC16_TARGET_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_target:target_secret_pass@127.0.0.1:23306/kp_crm_replica_v16_test".into()
    });
    let parsed_src = url::Url::parse(&source_url).unwrap();
    let parsed_tgt = url::Url::parse(&target_url).unwrap();
    assert_eq!(parsed_src.host_str(), Some("127.0.0.1"));
    assert_eq!(parsed_tgt.host_str(), Some("127.0.0.1"));

    let active_period = PeriodManager::current_period_lima();
    AppConfig {
        protocol: CdcProtocol::V3,
        environment: "local".into(),
        allow_apply: true,
        log_format: "text".into(),
        periodo_activo: active_period,
        enabled_periods: vec![active_period],
        execute_reports: false,
        source_url,
        source_max_connections: 5,
        source_min_connections: 1,
        source_timeout_secs: 30,
        target_url,
        target_schema: "kp_crm_replica_v16_test".into(),
        target_max_connections: 8,
        target_min_connections: 1,
        target_timeout_secs: 30,
        control_db: "kp_control_v16_test".into(),
        reports_db: "kp_reportes_v16_test".into(),
        authorized_source_dbs: vec!["kp_crm_cdc16_testing".into()],
        source_db_name: "kp_crm_cdc16_testing".into(),
        batch_size: 500,
        max_budget_secs: 1800,
        retry_attempts: 3,
        retry_backoff_ms: 50,
        enabled_tables: CrmTable::all_in_dependency_order()
            .iter()
            .map(|t| t.table_name().to_string())
            .collect(),
    }
}

fn read_vm_hwm() -> String {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find(|l| l.starts_with("VmHWM:"))
        .map(str::trim)
        .unwrap_or("unavailable")
        .to_string()
}

#[tokio::test]
#[ignore = "isolated Docker incremental reports benchmark"]
async fn isolated_reports_incremental_benchmark() {
    assert_eq!(
        std::env::var("KP_BENCH_DISPOSABLE_DOCKER").as_deref(),
        Ok("1")
    );
    let k: usize = std::env::var("KP_REPORT_BENCH_CLIENTS")
        .unwrap()
        .parse()
        .unwrap();
    assert!([1, 10, 100, 500, 1000].contains(&k));

    let portfolio_size: usize = 10_000;
    let cfg = bench_cfg();
    let pools = DbPools::init(&cfg).await.unwrap();
    let manifest = ManifestV3::get();
    sqlx::query(
        "UPDATE crm_sync_state_v3 SET capture_active = 1, manifest_sha256 = ? WHERE id = 1",
    )
    .bind(&manifest.sha256)
    .execute(&pools.source)
    .await
    .unwrap();

    for table in CrmTable::all_in_dependency_order().iter().rev() {
        sqlx::query(&format!("DELETE FROM `{}`", table.table_name()))
            .execute(&pools.source)
            .await
            .unwrap();
        sqlx::query(&format!(
            "DELETE FROM `{}`.`{}`",
            cfg.target_schema,
            table.table_name()
        ))
        .execute(&pools.target)
        .await
        .unwrap();
    }
    sqlx::query("DELETE FROM crm_sync_dirty_v3")
        .execute(&pools.source)
        .await
        .unwrap();
    for ct in [
        "crm_sync_cdc_revisions",
        "crm_sync_cambios",
        "crm_sync_reportes_pendientes",
        "crm_sync_runs",
        "crm_sync_locks",
        "crm_sync_state_local",
    ] {
        sqlx::query(&format!("DELETE FROM `{}`.`{}`", cfg.control_db, ct))
            .execute(&pools.target)
            .await
            .unwrap();
    }
    let excluidas_tbl = PeriodManager::exclusions_table_name(cfg.periodo_activo);
    if excluidas_tbl != "asignaciones_excluidas_202612" {
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` LIKE `{}`.asignaciones_excluidas_202612",
            cfg.reports_db, excluidas_tbl, cfg.reports_db
        ))
        .execute(&pools.target)
        .await
        .unwrap();
    }
    for rt in [
        "asignaciones",
        excluidas_tbl.as_str(),
        "asignaciones_log_gestores",
    ] {
        sqlx::query(&format!("DELETE FROM `{}`.`{}`", cfg.reports_db, rt))
            .execute(&pools.target)
            .await
            .unwrap();
    }

    let state = MariaDbCdcV3Reader::new(pools.source.clone())
        .get_state_v3()
        .await
        .unwrap();
    let mut tx = pools.target.begin().await.unwrap();
    AuditLogger::set_local_baseline_tx_v3(
        &mut tx,
        &cfg.control_db,
        &state.epoch,
        &state.manifest_sha256,
        None,
        None,
        Some("reports bench"),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Poblar 10,000 clientes en réplica (directo en fixture + asignaciones) y origen
    sqlx::query("INSERT INTO users (id,name,email,role,password) VALUES (1,'Gestor Base','gb@t.test','asesor','pw'),(2,'Gestor Nuevo','gn@t.test','asesor','pw')")
        .execute(&pools.source).await.unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.users (id,name,role,active) VALUES (1,'Gestor Base','asesor',1),(2,'Gestor Nuevo','asesor',1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    for base in (0..portfolio_size).step_by(1000) {
        let count = (portfolio_size - base).min(1000);
        let cc_vals: Vec<String> = (1..=count)
            .map(|i| {
                let id = base + i;
                format!("({id},'DOC{id:06}','OP{id:06}','BCP','2026-01',100.00)")
            })
            .collect();
        let ac_vals: Vec<String> = (1..=count)
            .map(|i| {
                let id = base + i;
                format!("({id},{id},'DOC{id:06}','OP{id:06}',1,'Gestor Base','2026-12-01 08:00:00','aprobada','carga_masiva')")
            })
            .collect();
        let active_period = cfg.periodo_activo;
        let asig_vals: Vec<String> = (1..=count)
            .map(|i| {
                let id = base + i;
                format!("({id},{active_period},'DOC{id:06}','BCP','2026-01','Gestor Base','Gestor Base',1,100.00,10.00)")
            })
            .collect();

        sqlx::query(&format!(
            "INSERT INTO `{}`.clientes_cuentas (id,numdoc,operacion,entidad,cosecha,deuda_capital) VALUES {}",
            cfg.target_schema,
            cc_vals.join(",")
        ))
        .execute(&pools.target)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{}`.asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado,origen) VALUES {}",
            cfg.target_schema,
            ac_vals.join(",")
        ))
        .execute(&pools.target)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES {}",
            cfg.reports_db,
            asig_vals.join(",")
        ))
        .execute(&pools.target)
        .await
        .unwrap();

        // Poblar origen para los K primeros registros mutables (evitando insertar 10k triggers en origen si no cambian)
        if base < k {
            let take_n = (k - base).min(1000);
            let src_cc: Vec<String> = cc_vals.iter().take(take_n).cloned().collect();
            let src_ac: Vec<String> = ac_vals.iter().take(take_n).cloned().collect();
            sqlx::query(&format!(
                "INSERT INTO clientes_cuentas (id,numdoc,operacion,entidad,cosecha,deuda_capital) VALUES {}",
                src_cc.join(",")
            ))
            .execute(&pools.source)
            .await
            .unwrap();
            sqlx::query(&format!(
                "INSERT INTO asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado,origen) VALUES {}",
                src_ac.join(",")
            ))
            .execute(&pools.source)
            .await
            .unwrap();
        }
    }

    sqlx::query("DELETE FROM crm_sync_dirty_v3")
        .execute(&pools.source)
        .await
        .unwrap();

    // Mutar exactamente K clientes en asignar_clientes y replicar por CDC (sin ejecutar reporte aún)
    sqlx::query(&format!(
        "UPDATE asignar_clientes SET asesor_destino_user_id = 2, name = 'Gestor Nuevo', fecha_solicitud = '2026-12-01 10:00:00' WHERE id <= {k}"
    ))
    .execute(&pools.source)
    .await
    .unwrap();

    let sync_summary = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone())
        .run_incremental_sync(&[], 500, 300, false, false)
        .await
        .unwrap();

    // Medir ruta incremental completa (resolución crm_sync_cambios + SP incremental + cola)
    let reports_pool = MySqlPool::connect(&format!(
        "mysql://kp_sync_reports_v16:reports_v16_secret_pass@127.0.0.1:23306/{}",
        cfg.reports_db
    ))
    .await
    .unwrap();

    let t_resolve = Instant::now();
    let run_id_str = sync_summary.run_id.to_string();
    let groups = IncrementalReportResolver::resolve_affected_groups_for_runs(
        &reports_pool,
        &cfg.control_db,
        &cfg.target_schema,
        std::slice::from_ref(&run_id_str),
    )
    .await
    .unwrap();
    let resolve_ms = t_resolve.elapsed().as_millis();
    assert_eq!(groups.len(), k);

    let t_inc_total = Instant::now();
    let processed = ReportExecutor::process_pending_reports_incremental(
        &reports_pool,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
    )
    .await
    .unwrap();
    let inc_total_ms = t_inc_total.elapsed().as_millis();
    assert!(processed >= 1);

    let updated_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones WHERE PERIODO = ? AND NUEVO_GESTOR = 'Gestor Nuevo'",
        cfg.reports_db
    ))
    .bind(cfg.periodo_activo)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(updated_cnt, k as i64);

    // Medir Handler_read_rnd_next real de sp_refresh_nuevo_gestor_incremental en una sola sesión
    sqlx::query(&format!(
        "UPDATE `{}`.asignaciones SET NUEVO_GESTOR = 'Gestor Base' WHERE ID <= {k}",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    let mut sess = reports_pool.acquire().await.unwrap();
    let rnd_before: u64 = sqlx::query("SHOW SESSION STATUS LIKE 'Handler_read_rnd_next'")
        .fetch_one(&mut *sess)
        .await
        .unwrap()
        .try_get::<String, _>(1)
        .unwrap()
        .parse()
        .unwrap();
    let groups_json = serde_json::to_string(&groups).unwrap();
    sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor_incremental(?, 1, '22222222-2222-2222-2222-222222222222', ?)",
        cfg.reports_db
    ))
    .bind(cfg.periodo_activo)
    .bind(&groups_json)
    .fetch_all(&mut *sess)
    .await
    .unwrap();
    let rnd_after: u64 = sqlx::query("SHOW SESSION STATUS LIKE 'Handler_read_rnd_next'")
        .fetch_one(&mut *sess)
        .await
        .unwrap()
        .try_get::<String, _>(1)
        .unwrap()
        .parse()
        .unwrap();
    let inc_rnd_next = rnd_after - rnd_before;
    drop(sess);

    // Restaurar y medir SP completo de referencia sp_refresh_nuevo_gestor sobre la misma cartera de 10,000 clientes
    sqlx::query(&format!(
        "UPDATE `{}`.asignaciones SET NUEVO_GESTOR = 'Gestor Base' WHERE ID <= {k}",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    let t_full = Instant::now();
    sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor(?, 1)",
        cfg.reports_db
    ))
    .bind(cfg.periodo_activo)
    .fetch_all(&pools.target)
    .await
    .unwrap();
    let full_ms = t_full.elapsed().as_millis();

    println!(
        "REPORT_BENCH_JSON {}",
        serde_json::json!({
            "portfolio_size": portfolio_size,
            "affected_clients": k,
            "resolve_ms": resolve_ms,
            "incremental_total_ms": inc_total_ms,
            "full_sp_ms": full_ms,
            "speedup_x": ((full_ms as f64 / inc_total_ms.max(1) as f64) * 100.0).round() / 100.0,
            "inc_handler_read_rnd_next": inc_rnd_next,
            "peak_process_rss": read_vm_hwm(),
        })
    );
}
