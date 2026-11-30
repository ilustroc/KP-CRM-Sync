//! Shared, unchanged harness for the validated baseline and optimized commit.
//! Run only against disposable Docker fixture accounts, never a tunnel/VPS.
use kp_crm_sync::{
    audit::AuditLogger, cdc::consumer::MariaDbDirtyTableReader, config::AppConfig,
    database::DbPools, sync::SyncEngine,
};
use sqlx::Row;
use std::time::Instant;

#[tokio::test]
#[ignore = "isolated Docker benchmark; see docs/rust-opt-01.md"]
async fn isolated_incremental_benchmark() {
    assert_eq!(
        std::env::var("KP_BENCH_DISPOSABLE_DOCKER").as_deref(),
        Ok("1")
    );
    let mut c = AppConfig::load().unwrap();
    assert!(!c.execute_reports);
    assert_eq!(c.source_db_name, "u480021566_prueba");
    assert_eq!(c.target_schema, "kp_crm_replica_v3_test");
    assert_eq!(c.control_db, "kp_control_v3_test");
    for (value, user, ports) in [
        (&c.source_url, "kp_lab", vec![13306, 33306]),
        (&c.target_url, "kp_sync_pilot", vec![23306]),
    ] {
        let url = url::Url::parse(value).unwrap();
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.username(), user);
        assert!(ports.contains(&url.port().unwrap()));
    }
    let n: usize = std::env::var("KP_BENCH_SIZE").unwrap().parse().unwrap();
    assert!([100, 500, 1000, 10000].contains(&n));
    let workload =
        std::env::var("KP_BENCH_WORKLOAD").unwrap_or_else(|_| "insert_clientes_cuentas".into());
    assert!(["insert_clientes_cuentas", "update_asignar_clientes"].contains(&workload.as_str()));
    let assignments = workload == "update_asignar_clientes";
    c.environment = "local".into();
    let mut direct = c.clone();
    direct.source_url = c.source_url.replace(":33306/", ":13306/");
    let fixture = DbPools::init(&direct).await.unwrap();
    for table in ["asignar_clientes", "clientes_cuentas", "users"] {
        sqlx::query(&format!("DELETE FROM {table}"))
            .execute(&fixture.source)
            .await
            .unwrap();
        sqlx::query(&format!("DELETE FROM {}.{table}", c.target_schema))
            .execute(&fixture.target)
            .await
            .unwrap();
    }
    sqlx::query("DELETE FROM crm_sync_dirty")
        .execute(&fixture.source)
        .await
        .unwrap();
    // Fixtures, not measured work; the consumer itself never deletes dirty directly.
    for table in [
        "crm_sync_cdc_revisions",
        "crm_sync_cambios",
        "crm_sync_reportes_pendientes",
    ] {
        sqlx::query(&format!("DELETE FROM {}.{table}", c.control_db))
            .execute(&fixture.target)
            .await
            .unwrap();
    }
    sqlx::query("UPDATE crm_sync_state SET capture_active=1 WHERE id=1")
        .execute(&fixture.source)
        .await
        .unwrap();
    let state = MariaDbDirtyTableReader::new(fixture.source.clone())
        .get_state()
        .await
        .unwrap();
    AuditLogger::set_local_epoch(&fixture.target, &c.control_db, &state.epoch, None, None)
        .await
        .unwrap();
    let (user, account) = if assignments {
        let user=sqlx::query("INSERT INTO users(name,email,password,role) VALUES ('bench','bench@test','fixture','asesor')")
            .execute(&fixture.source).await.unwrap().last_insert_id();
        let account = sqlx::query("INSERT INTO clientes_cuentas(numdoc) VALUES ('bench parent')")
            .execute(&fixture.source)
            .await
            .unwrap()
            .last_insert_id();
        (user, account)
    } else {
        (0, 0)
    };
    for base in (0..n).step_by(500) {
        let count = (n - base).min(500);
        let sql = if assignments {
            let values = format!(
                "('0000123456789012345678901234','000123','before',{account},{user},{user},{user})"
            );
            format!("INSERT INTO asignar_clientes(numdoc,operacion,name,cliente_cuenta_id,solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id) VALUES {}",vec![values;count].join(","))
        } else {
            format!(
                "INSERT INTO clientes_cuentas(numdoc) VALUES {}",
                vec!["('0000123456789012345678901234')"; count].join(",")
            )
        };
        sqlx::query(&sql).execute(&fixture.source).await.unwrap();
    }
    if assignments {
        SyncEngine::new(fixture.source.clone(), fixture.target.clone(), direct)
            .run_incremental_sync(&[], 500, 7200, false, false)
            .await
            .unwrap();
        for table in [
            "crm_sync_cdc_revisions",
            "crm_sync_cambios",
            "crm_sync_reportes_pendientes",
        ] {
            sqlx::query(&format!("DELETE FROM {}.{table}", c.control_db))
                .execute(&fixture.target)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE asignar_clientes SET name='after' WHERE name='before'")
            .execute(&fixture.source)
            .await
            .unwrap();
    }
    let p = DbPools::init(&c).await.unwrap();
    let ping = Instant::now();
    sqlx::query("SELECT 1").fetch_one(&p.source).await.unwrap();
    let probe_us = ping.elapsed().as_micros();
    let start = Instant::now();
    let summary = SyncEngine::new(p.source.clone(), p.target.clone(), c.clone())
        .run_incremental_sync(&[], 500, 7200, false, false)
        .await
        .unwrap();
    let elapsed = start.elapsed().as_micros();
    assert_eq!(summary.inserts, if assignments { 0 } else { n });
    assert_eq!(summary.updates, if assignments { n } else { 0 });
    assert_eq!(summary.deletes + summary.no_ops, 0);
    assert_eq!(
        MariaDbDirtyTableReader::new(fixture.source.clone())
            .count_pending()
            .await
            .unwrap(),
        0
    );
    for table in [
        "crm_sync_cambios",
        "crm_sync_reportes_pendientes",
        "crm_sync_cdc_revisions",
    ] {
        let count: i64 = sqlx::query(&format!("SELECT COUNT(*) FROM {}.{table}", c.control_db))
            .fetch_one(&fixture.target)
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, n as i64);
    }
    let count: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM {}.crm_sync_cdc_revisions WHERE confirmed_to_source=1",
        c.control_db
    ))
    .fetch_one(&fixture.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(count, n as i64);
    let count: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM {}.{} WHERE numdoc='0000123456789012345678901234' {}",
        c.target_schema,
        if assignments {
            "asignar_clientes"
        } else {
            "clientes_cuentas"
        },
        if assignments {
            "AND name='after' AND operacion='000123'"
        } else {
            ""
        }
    ))
    .fetch_one(&fixture.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(count, n as i64);
    let rss = std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find(|s| s.starts_with("VmHWM:"))
        .unwrap_or("unavailable")
        .to_string();
    let details: serde_json::Value = sqlx::query(&format!(
        "SELECT detalles_json FROM {}.crm_sync_runs WHERE run_id=?",
        c.control_db
    ))
    .bind(summary.run_id.to_string())
    .fetch_one(&fixture.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(
        details.get("stages").is_some(),
        std::env::var("KP_BENCH_VARIANT").as_deref() == Ok("optimized"),
        "benchmark compiled the wrong variant"
    );
    println!(
        "BENCH_JSON {}",
        serde_json::json!({"variant":std::env::var("KP_BENCH_VARIANT").unwrap(),
        "changes":n,"latency_ms":std::env::var("KP_BENCH_LATENCY_MS").unwrap(),
        "elapsed_us":elapsed,"probe_us":probe_us,"peak_process_rss":rss,"stages":details.get("stages"),
        "batch_size":500,"workload":workload,"run_id":summary.run_id.to_string()})
    );
}
