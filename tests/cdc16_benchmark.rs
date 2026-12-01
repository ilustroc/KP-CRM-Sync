//! Benchmark aislado CDC-16 v3 (16 tablas, 194 columnas, CCD y eliminaciones multi-FK).
//! Ejecutar exclusivamente contra contenedores Docker locales desechables, nunca túnel/VPS.

use kp_crm_sync::audit::AuditLogger;
use kp_crm_sync::cdc::consumer::MariaDbCdcV3Reader;
use kp_crm_sync::config::{AppConfig, CdcProtocol};
use kp_crm_sync::database::DbPools;
use kp_crm_sync::domain::manifest::ManifestV3;
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::sync::SyncEngine;
use sqlx::{MySqlPool, Row};
use std::time::Instant;

fn bench_config() -> AppConfig {
    let source_url = std::env::var("KP_CDC16_LAB_SOURCE_URL").unwrap_or_else(|_| {
        "mysql://kp_lab_v16:lab_v16_fixture_only@127.0.0.1:13306/kp_crm_cdc16_testing".into()
    });
    let target_url = std::env::var("KP_CDC16_LAB_TARGET_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_pilot_v16:pilot_v16_secret_pass@127.0.0.1:23306/kp_crm_replica_v16_test"
            .into()
    });
    for (label, raw_url, expected_user, expected_port) in [
        ("source", &source_url, "kp_lab_v16", 13306u16),
        ("target", &target_url, "kp_sync_pilot_v16", 23306u16),
    ] {
        let parsed = url::Url::parse(raw_url).unwrap();
        assert_eq!(parsed.host_str(), Some("127.0.0.1"), "{label} host");
        assert_eq!(parsed.username(), expected_user, "{label} user");
        assert_eq!(parsed.port(), Some(expected_port), "{label} port");
    }

    AppConfig {
        protocol: CdcProtocol::V3,
        environment: "local".into(),
        allow_apply: true,
        log_format: "text".into(),
        periodo_activo: 202611,
        enabled_periods: vec![202611, 202612],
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

async fn clear_tables_and_control(cfg: &AppConfig, source: &MySqlPool, target: &MySqlPool) {
    for table in CrmTable::all_in_dependency_order().iter().rev() {
        sqlx::query(&format!("DELETE FROM `{}`", table.table_name()))
            .execute(source)
            .await
            .unwrap();
        sqlx::query(&format!(
            "DELETE FROM `{}`.`{}`",
            cfg.target_schema,
            table.table_name()
        ))
        .execute(target)
        .await
        .unwrap();
    }
    sqlx::query("DELETE FROM crm_sync_dirty_v3")
        .execute(source)
        .await
        .unwrap();
    clear_control_tables(cfg, target).await;
}

async fn clear_control_tables(cfg: &AppConfig, target: &MySqlPool) {
    for ct in [
        "crm_sync_cdc_revisions",
        "crm_sync_cambios",
        "crm_sync_reportes_pendientes",
        "crm_sync_runs",
        "crm_sync_locks",
    ] {
        sqlx::query(&format!("DELETE FROM `{}`.`{}`", cfg.control_db, ct))
            .execute(target)
            .await
            .unwrap();
    }
}

async fn sync_base_parents(cfg: &AppConfig, pools: &DbPools) {
    sqlx::query(
        "INSERT INTO users (id, name, email, role, password) VALUES (1, 'Bench User', 'bench@local.test', 'asesor', 'bench')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO clientes_cuentas (id, numdoc, operacion) VALUES (1, '00001234', '000001')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone())
        .run_incremental_sync(&[], 500, 300, false, false)
        .await
        .unwrap();
    clear_control_tables(cfg, &pools.target).await;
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
#[ignore = "isolated CDC-16 Docker benchmark"]
async fn isolated_cdc16_benchmark() {
    assert_eq!(
        std::env::var("KP_BENCH_DISPOSABLE_DOCKER").as_deref(),
        Ok("1")
    );
    let n: usize = std::env::var("KP_BENCH_SIZE").unwrap().parse().unwrap();
    assert!([100, 500, 1000, 10000].contains(&n));
    let workload = std::env::var("KP_BENCH_WORKLOAD").unwrap_or_else(|_| "asignar_insert".into());
    assert!(matches!(
        workload.as_str(),
        "asignar_insert" | "asignar_update" | "ccd_graph" | "delete_multi_fk"
    ));

    let cfg = bench_config();
    let pools = DbPools::init(&cfg).await.unwrap();
    let manifest = ManifestV3::get();
    sqlx::query(
        "UPDATE crm_sync_state_v3 SET capture_active = 1, manifest_sha256 = ? WHERE id = 1",
    )
    .bind(&manifest.sha256)
    .execute(&pools.source)
    .await
    .unwrap();

    clear_tables_and_control(&cfg, &pools.source, &pools.target).await;

    let reader = MariaDbCdcV3Reader::new(pools.source.clone());
    let state = reader.get_state_v3().await.unwrap();
    let mut tx = pools.target.begin().await.unwrap();
    AuditLogger::set_local_baseline_tx_v3(
        &mut tx,
        &cfg.control_db,
        &state.epoch,
        &state.manifest_sha256,
        None,
        None,
        Some("cdc16 bench"),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    sync_base_parents(&cfg, &pools).await;

    let mut expected_inserts = 0usize;
    let mut expected_updates = 0usize;
    let expected_dirty_rows = n;

    match workload.as_str() {
        "asignar_insert" | "asignar_update" => {
            for base in (0..n).step_by(500) {
                let count = (n - base).min(500);
                let vals: Vec<String> = (1..=count)
                    .map(|i| {
                        let id = base + i;
                        format!("({id},'00001234','000123','before',1,1,1,1,'2026-01-01 10:00:00')")
                    })
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO asignar_clientes (id,numdoc,operacion,name,cliente_cuenta_id,solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id,fecha_solicitud) VALUES {}",
                    vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();
            }
            if workload == "asignar_update" {
                SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone())
                    .run_incremental_sync(&[], 500, 600, false, false)
                    .await
                    .unwrap();
                clear_control_tables(&cfg, &pools.target).await;
                sqlx::query("UPDATE asignar_clientes SET name='after', updated_at=updated_at")
                    .execute(&pools.source)
                    .await
                    .unwrap();
                expected_updates = n;
            } else {
                expected_inserts = n;
            }
        }
        "ccd_graph" => {
            // Distribuir N cambios reales en las 3 tablas CCD (~1/3 cada una)
            let arch_n = n / 3 + usize::from(n % 3 > 0);
            let cli_n = n / 3 + usize::from(n % 3 > 1);
            let rel_n = n / 3;
            assert_eq!(arch_n + cli_n + rel_n, n);

            for base in (0..arch_n).step_by(500) {
                let count = (arch_n - base).min(500);
                let vals: Vec<String> = (1..=count)
                    .map(|i| {
                        let id = base + i;
                        format!(
                            "({id},'local','ccd/{id}.pdf','{:064x}',4096,'application/pdf','f{id}.pdf','2026-01-01 12:00:00')",
                            id
                        )
                    })
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO ccd_archivos (id,disk,path,sha256,size_bytes,mime_type,nombre_original,verified_at) VALUES {}",
                    vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();
            }
            for base in (0..cli_n).step_by(500) {
                let count = (cli_n - base).min(500);
                let vals: Vec<String> = (1..=count)
                    .map(|i| {
                        let id = base + i;
                        format!("({id},'00001234','f{id}.pdf',{id})")
                    })
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO ccd_clientes (id,numdoc,pdf,ccd_archivo_id) VALUES {}",
                    vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();
            }
            for base in (0..rel_n).step_by(500) {
                let count = (rel_n - base).min(500);
                let vals: Vec<String> = (1..=count)
                    .map(|i| {
                        let id = base + i;
                        format!("({id},{id},1,1)")
                    })
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO ccd_cliente_cuenta (id,ccd_cliente_id,cliente_cuenta_id,confirmado_por_user_id) VALUES {}",
                    vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();
            }
            expected_inserts = n;
        }
        "delete_multi_fk" => {
            // N cambios reales distribuidos en 5 tablas con eliminaciones padre (SET NULL + CASCADE multi-tabla)
            let per_group = n / 5;
            assert_eq!(per_group * 5, n);
            for base in (0..per_group).step_by(500) {
                let count = (per_group - base).min(500);
                let lote_vals: Vec<String> = (1..=count)
                    .map(|i| format!("({},'lote_{}.csv',1)", base + i, base + i))
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO pagos_lotes (id,archivo,usuario_id) VALUES {}",
                    lote_vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();

                let pago_vals: Vec<String> = (1..=count)
                    .map(|i| format!("({},{},'00001234','000001','15.00')", base + i, base + i))
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO pagos (id,lote_id,numdoc,operacion,monto_pagado) VALUES {}",
                    pago_vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();

                let prom_vals: Vec<String> = (1..=count)
                    .map(|i| format!("({},'00001234','2026-01-01','50.00',1)", base + i))
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO promesas_pago (id,numdoc,fecha_promesa,monto,user_id) VALUES {}",
                    prom_vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();

                let cuota_vals: Vec<String> = (1..=count)
                    .map(|i| format!("({},{},1,'2026-02-01','50.00')", base + i, base + i))
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO promesa_cuotas (id,promesa_id,nro,fecha,monto) VALUES {}",
                    cuota_vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();

                let op_vals: Vec<String> = (1..=count)
                    .map(|i| format!("({},{},'000001')", base + i, base + i))
                    .collect();
                sqlx::query(&format!(
                    "INSERT INTO promesa_operaciones (id,promesa_id,operacion) VALUES {}",
                    op_vals.join(",")
                ))
                .execute(&pools.source)
                .await
                .unwrap();
            }

            SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone())
                .run_incremental_sync(&[], 500, 1200, false, false)
                .await
                .unwrap();
            clear_control_tables(&cfg, &pools.target).await;

            // Eliminar padres en origen: dispara SET NULL (pagos) + CASCADE (cuotas + operaciones)
            sqlx::query("DELETE FROM pagos_lotes")
                .execute(&pools.source)
                .await
                .unwrap();
            sqlx::query("DELETE FROM promesas_pago")
                .execute(&pools.source)
                .await
                .unwrap();
        }
        _ => unreachable!(),
    }

    assert_eq!(
        reader.count_pending_v3().await.unwrap(),
        expected_dirty_rows as i64
    );

    let start = Instant::now();
    let summary = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone())
        .run_incremental_sync(&[], 500, 1800, false, false)
        .await
        .unwrap();
    let elapsed = start.elapsed();

    if workload == "delete_multi_fk" {
        assert_eq!(summary.inserts, 0);
        assert_eq!(summary.updates + summary.deletes + summary.no_ops, n);
        assert!(summary.deletes >= (n / 5) * 2);
    } else {
        assert_eq!(summary.inserts, expected_inserts);
        assert_eq!(summary.updates, expected_updates);
        assert_eq!(summary.deletes, 0);
        assert_eq!(summary.no_ops, 0);
    }
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    if workload == "delete_multi_fk" {
        let per_group = (n / 5) as i64;
        for tbl in [
            "pagos_lotes",
            "promesas_pago",
            "promesa_cuotas",
            "promesa_operaciones",
        ] {
            let rem: i64 = sqlx::query(&format!(
                "SELECT COUNT(*) FROM `{}`.{tbl}",
                cfg.target_schema
            ))
            .fetch_one(&pools.target)
            .await
            .unwrap()
            .get(0);
            assert_eq!(rem, 0, "{tbl} debe quedar vacío tras DELETE CASCADE");
        }
        let null_pagos: i64 = sqlx::query(&format!(
            "SELECT COUNT(*) FROM `{}`.pagos WHERE lote_id IS NULL",
            cfg.target_schema
        ))
        .fetch_one(&pools.target)
        .await
        .unwrap()
        .get(0);
        assert_eq!(null_pagos, per_group);
    }

    let details: serde_json::Value = sqlx::query(&format!(
        "SELECT detalles_json FROM `{}`.crm_sync_runs WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(summary.run_id.to_string())
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);

    let secs = elapsed.as_secs_f64().max(0.0001);
    let throughput = (n as f64) / secs;
    println!(
        "CDC16_BENCH_JSON {}",
        serde_json::json!({
            "workload": workload,
            "changes": n,
            "elapsed_ms": elapsed.as_millis(),
            "throughput_changes_per_sec": (throughput * 100.0).round() / 100.0,
            "peak_process_rss": read_vm_hwm(),
            "inserts": summary.inserts,
            "updates": summary.updates,
            "deletes": summary.deletes,
            "no_ops": summary.no_ops,
            "stages": details.get("stages"),
            "run_id": summary.run_id.to_string(),
        })
    );
}
