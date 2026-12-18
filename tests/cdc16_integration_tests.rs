use kp_crm_sync::audit::logger::AckResolution;
use kp_crm_sync::audit::AuditLogger;
use kp_crm_sync::cdc::consumer::MariaDbCdcV3Reader;
use kp_crm_sync::config::{AppConfig, CdcProtocol};
use kp_crm_sync::database::{DatabaseService, DbPools};
use kp_crm_sync::domain::key::CdcKey;
use kp_crm_sync::domain::manifest::{compute_spec_row_digest, ManifestV3};
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::reconciliation::ReconciliationEngine;
use kp_crm_sync::sync::{BatchProcessor, BootstrapEngine, SyncEngine};
use sqlx::{MySqlPool, Row};
use uuid::Uuid;

fn cdc16_config() -> AppConfig {
    let source_url = std::env::var("KP_CDC16_SOURCE_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_source:source_secret_pass@127.0.0.1:13306/kp_crm_cdc16_testing".into()
    });
    let target_url = std::env::var("KP_CDC16_TARGET_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_target:target_secret_pass@127.0.0.1:23306/kp_crm_replica_v16_test".into()
    });
    let source_db_name = kp_crm_sync::config::extract_db_name_from_url(&source_url)
        .unwrap_or_else(|| "kp_crm_cdc16_testing".into());

    AppConfig {
        protocol: CdcProtocol::V3,
        environment: "local".into(),
        allow_apply: true,
        log_format: "text".into(),
        periodo_activo: 202611,
        enabled_periods: vec![202611, 202612],
        execute_reports: false,
        source_url,
        source_max_connections: 4,
        source_min_connections: 1,
        source_timeout_secs: 30,
        target_url,
        target_schema: "kp_crm_replica_v16_test".into(),
        target_max_connections: 4,
        target_min_connections: 1,
        target_timeout_secs: 30,
        control_db: "kp_control_v16_test".into(),
        reports_db: "kp_reportes_v16_test".into(),
        authorized_source_dbs: vec!["u480021566_prueba".into(), "kp_crm_cdc16_testing".into()],
        source_db_name,
        batch_size: 500,
        max_budget_secs: 120,
        retry_attempts: 3,
        retry_backoff_ms: 50,
        enabled_tables: CrmTable::all_in_dependency_order()
            .iter()
            .map(|t| t.table_name().to_string())
            .collect(),
    }
}

async fn reset_cdc16_env() -> (AppConfig, DbPools) {
    let cfg = cdc16_config();
    let pools = DbPools::init(&cfg)
        .await
        .expect("Debe conectar a contenedores MariaDB/MySQL CDC-16");

    let manifest = ManifestV3::get();
    sqlx::query(
        "UPDATE crm_sync_state_v3 SET capture_active = 1, manifest_sha256 = ? WHERE id = 1",
    )
    .bind(&manifest.sha256)
    .execute(&pools.source)
    .await
    .unwrap();

    // Limpiar en orden inverso topológico para respetar FKs de origen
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
        sqlx::query(&format!("DELETE FROM `{}`.`{ct}`", cfg.control_db))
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
        Some("cdc16 test baseline"),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    (cfg, pools)
}

async fn seed_16_graph(source: &MySqlPool) {
    let raw = include_str!("fixtures/cdc16/seed.sql");
    for stmt in raw.split(';') {
        let trimmed: String = stmt
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        let s = trimmed.trim();
        if !s.is_empty() {
            sqlx::query(s).execute(source).await.unwrap();
        }
    }
}

#[tokio::test]
async fn cdc16_01_schema_verification_drift_detection_and_isolation() {
    let (cfg, pools) = reset_cdc16_env().await;

    // 1. Verificar esquema candidato de 16 tablas / 194 columnas
    DatabaseService::verify_replica_v3_schema(&pools.target, &cfg.target_schema)
        .await
        .expect("kp_crm_replica_v16_test debe cumplir exactamente manifest-v3.json");

    // 2. Detectar deriva ante columna extra o ausente en esquema temporal
    let root_target = MySqlPool::connect("mysql://root:root_target_pass@127.0.0.1:23306")
        .await
        .unwrap();
    sqlx::query("CREATE DATABASE IF NOT EXISTS kp_crm_cdc16_drift_tmp CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        .execute(&root_target)
        .await
        .unwrap();
    for t in CrmTable::all_in_dependency_order() {
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS kp_crm_cdc16_drift_tmp.`{}` LIKE `{}`.`{}`",
            t.table_name(),
            cfg.target_schema,
            t.table_name()
        ))
        .execute(&root_target)
        .await
        .unwrap();
    }
    sqlx::query("ALTER TABLE kp_crm_cdc16_drift_tmp.users ADD COLUMN password VARCHAR(255) NULL")
        .execute(&root_target)
        .await
        .unwrap();
    let drift_res =
        DatabaseService::verify_replica_v3_schema(&root_target, "kp_crm_cdc16_drift_tmp").await;
    assert!(
        drift_res.is_err(),
        "Deriva con columna excluida 'users.password' debe fallar de forma cerrada"
    );
    sqlx::query("DROP DATABASE IF EXISTS kp_crm_cdc16_drift_tmp")
        .execute(&root_target)
        .await
        .unwrap();

    // 3. Validar aislamiento cruzado: v3 no puede apuntar al piloto v1/v2 de 3 tablas
    let mut bad_cfg = cfg.clone();
    bad_cfg.target_schema = "kp_crm_replica_v3_test".into();
    assert!(
        DatabaseService::verify_replica_v3_schema(&pools.target, &bad_cfg.target_schema)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn cdc16_02_full_16_tables_194_columns_crud_types_and_exclusions() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // Casos límite adicionales: u32::MAX en migrations y cuota_dia = 255
    sqlx::query("INSERT INTO migrations (id, migration, batch) VALUES (4294967295, 'max_u32', 2)")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("UPDATE promesas_pago SET cuota_dia = 255, updated_at = updated_at WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    let s1 = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s1.inserts, 17);
    assert_eq!(
        MariaDbCdcV3Reader::new(pools.source.clone())
            .count_pending_v3()
            .await
            .unwrap(),
        0
    );

    // Verificar paridad exacta byte-a-byte de todas las 16 tablas y 194 columnas
    for table in CrmTable::all_in_dependency_order() {
        let mut s_conn = pools.source.acquire().await.unwrap();
        let mut t_conn = pools.target.acquire().await.unwrap();
        let key = if table == CrmTable::Notifications {
            vec![CdcKey::text("Avisó-😀")]
        } else if table == CrmTable::Migrations {
            vec![CdcKey::uint(101), CdcKey::uint(4294967295)]
        } else {
            vec![CdcKey::uint(101)]
        };
        let src_map = DatabaseService::fetch_rows_by_cdc_keys_conn(&mut s_conn, None, table, &key)
            .await
            .unwrap();
        let tgt_map = DatabaseService::fetch_rows_by_cdc_keys_conn(
            &mut t_conn,
            Some(&cfg.target_schema),
            table,
            &key,
        )
        .await
        .unwrap();
        assert_eq!(src_map.len(), tgt_map.len(), "table {}", table.table_name());
        for (k, s_row) in &src_map {
            let t_row = tgt_map.get(k).expect("fila debe existir en réplica");
            assert_eq!(
                compute_spec_row_digest(table, s_row).unwrap(),
                compute_spec_row_digest(table, t_row).unwrap(),
                "Digest exacto debe coincidir para {}.{}",
                table.table_name(),
                k
            );
        }
    }

    // Verificar preservación exacta de JSON texto (espacios incluidos) y u64::MAX
    let filters_bytes: Option<Vec<u8>> = sqlx::query(&format!(
        "SELECT filters FROM `{}`.ccd_association_runs WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("filters");
    let filters = filters_bytes.map(|b| String::from_utf8(b).unwrap());
    assert_eq!(filters.as_deref(), Some(r#"{ "id": "0007" }"#));

    let size_bytes: u64 = sqlx::query(&format!(
        "SELECT size_bytes FROM `{}`.ccd_archivos WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("size_bytes");
    assert_eq!(size_bytes, u64::MAX);

    // Modificar solo columnas excluidas sin tocar updated_at -> no debe generar dirty
    sqlx::query("UPDATE users SET password='secret2', remember_token='tok', email_verified_at=UTC_TIMESTAMP(), updated_at=updated_at WHERE id=101")
        .execute(&pools.source).await.unwrap();
    sqlx::query(
        "UPDATE notifications SET data='secret-data', updated_at=updated_at WHERE id='Avisó-😀'",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    assert_eq!(
        MariaDbCdcV3Reader::new(pools.source.clone())
            .count_pending_v3()
            .await
            .unwrap(),
        0
    );

    // Modificar secreto + campo autorizado updated_at -> sí debe replicar updated_at sin copiar secreto
    sqlx::query(
        "UPDATE users SET password='secret3', updated_at='2026-02-02 10:00:00' WHERE id=101",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    let s_sec = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s_sec.updates, 1);

    // UPDATES sin cambiar updated_at en las 16 tablas
    let updates = [
        ("migrations", "migration='Fixture'", "101"),
        (
            "users",
            "name='PERSONA SINTÉTICA', updated_at=updated_at",
            "101",
        ),
        (
            "clientes_cuentas",
            "deuda_total=123.45, updated_at=updated_at",
            "101",
        ),
        (
            "ccd_archivos",
            "path='fixture/new.pdf', updated_at=updated_at",
            "101",
        ),
        (
            "pagos_lotes",
            "total_registros=4, updated_at=updated_at",
            "101",
        ),
        (
            "ccd_association_runs",
            "processed=4, updated_at=updated_at",
            "101",
        ),
        (
            "asignar_clientes",
            "estado='rechazada', updated_at=updated_at",
            "101",
        ),
        (
            "cliente_bloqueos",
            "motivo='fixture', updated_at=updated_at",
            "101",
        ),
        (
            "cna_solicitudes",
            "nota='fixture', updated_at=updated_at",
            "101",
        ),
        ("ccd_clientes", "pdf='new.pdf'", "101"),
        ("pagos", "monto_pagado=12.50, updated_at=updated_at", "101"),
        ("promesas_pago", "monto=12.50, updated_at=updated_at", "101"),
        (
            "notifications",
            "type='Fixture', updated_at=updated_at",
            "Avisó-😀",
        ),
        (
            "ccd_cliente_cuenta",
            "estado='confirmada', updated_at=updated_at",
            "101",
        ),
        (
            "promesa_cuotas",
            "monto=12.50, updated_at=updated_at",
            "101",
        ),
        (
            "promesa_operaciones",
            "operacion='000008', updated_at=updated_at",
            "101",
        ),
    ];
    for (tbl, set_clause, id_val) in updates {
        sqlx::query(&format!("UPDATE `{tbl}` SET {set_clause} WHERE id = ?"))
            .bind(id_val)
            .execute(&pools.source)
            .await
            .unwrap();
    }
    let s2 = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s2.updates, 16);

    // DELETES en orden inverso
    for tbl in ManifestV3::get().ordered_tables.iter().rev() {
        sqlx::query(&format!("DELETE FROM `{}`", tbl.table_name()))
            .execute(&pools.source)
            .await
            .unwrap();
    }
    let s3 = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s3.deletes, 17);
    assert_eq!(
        MariaDbCdcV3Reader::new(pools.source.clone())
            .count_pending_v3()
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn cdc16_03_text_aliases_and_pk_moves() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    // 1. Cambio de grafía equivalente bajo utf8mb4_unicode_ci ('Avisó-😀' -> 'AVISO-😀')
    sqlx::query("UPDATE notifications SET id = 'AVISO-😀' WHERE id = 'Avisó-😀'")
        .execute(&pools.source)
        .await
        .unwrap();
    let s_alias = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s_alias.updates, 1);

    let stored_id: String = sqlx::query(&format!(
        "SELECT id FROM `{}`.notifications WHERE id = 'AVISO-😀'",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("id");
    assert_eq!(stored_id, "AVISO-😀");

    // 2. Movimiento a otra identidad lógica ('AVISO-😀' -> 'Otra-😀')
    sqlx::query("UPDATE notifications SET id = 'Otra-😀' WHERE id = 'AVISO-😀'")
        .execute(&pools.source)
        .await
        .unwrap();
    let s_move = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s_move.inserts, 1);
    assert_eq!(s_move.deletes, 1);

    let otra_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.notifications WHERE BINARY id = BINARY 'Otra-😀'",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("cnt");
    assert_eq!(otra_cnt, 1);

    // 3. Cambio de PK numérico a u64::MAX
    sqlx::query("UPDATE ccd_association_runs SET id = 18446744073709551615 WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    let s_num = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s_num.inserts, 1);
    assert_eq!(s_num.deletes, 1);
}

#[tokio::test]
async fn cdc16_04_all_16_fks_batch_one_observer_cascades_set_null_and_restrict() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // Forzar en dirty que los hijos profundos tengan fecha anterior a padres (batch_size=1)
    sqlx::query(
        "UPDATE crm_sync_dirty_v3 SET fecha_utc = '2000-01-01 00:00:00.000000' WHERE tabla IN ('ccd_cliente_cuenta', 'asignar_clientes', 'promesa_cuotas', 'promesa_operaciones')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE crm_sync_dirty_v3 SET fecha_utc = '2000-01-02 00:00:00.000000' WHERE tabla IN ('ccd_clientes', 'promesas_pago', 'pagos')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let reader = MariaDbCdcV3Reader::new(pools.source.clone());
    loop {
        let state = reader.get_state_v3().await.unwrap();
        let snap = reader
            .fetch_snapshot_batch_v3(1, &pools.target, &cfg.target_schema)
            .await
            .unwrap();
        if snap.records.is_empty() {
            break;
        }
        let res = BatchProcessor::process_v3_snapshot_batch(
            &pools.target,
            &cfg.target_schema,
            &cfg.control_db,
            &cfg.source_db_name,
            &snap,
            Uuid::new_v4(),
            cfg.periodo_activo,
            false,
        )
        .await
        .unwrap();

        // Observador independiente tras CADA COMMIT individual con batch_size=1
        let violations =
            DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
                .await
                .unwrap();
        assert!(
            violations.is_empty(),
            "Violación de integridad referencial tras COMMIT con batch=1: {:?}",
            violations
        );

        let outcomes = reader
            .acknowledge_batch_v3(&state.epoch, &res.confirmed_revisions)
            .await
            .unwrap();
        let resolutions: Vec<AckResolution> = outcomes.iter().map(|o| o.resolution).collect();
        AuditLogger::mark_batch_ack_resolution_v3(
            &pools.target,
            &cfg.control_db,
            &cfg.source_db_name,
            &state.epoch,
            &res.confirmed_revisions,
            &resolutions,
        )
        .await
        .unwrap();
    }

    // Probar CASCADE (promesas_pago -> promesa_cuotas, promesa_operaciones) con padre primero
    sqlx::query("DELETE FROM promesas_pago WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE crm_sync_dirty_v3 SET fecha_utc = '1999-01-01 00:00:00.000000' WHERE tabla = 'promesas_pago' AND fila_id = '101'",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    let s_cas = engine
        .run_incremental_sync(&[], 1, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s_cas.deletes, 3);
    assert_eq!(s_cas.no_ops, 0);
    assert!(
        DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
            .await
            .unwrap()
            .is_empty()
    );

    // Probar RESTRICT: eliminar rama CCD completa con batch_size=1 y padre con fecha anterior
    sqlx::query("DELETE FROM ccd_cliente_cuenta WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM ccd_clientes WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM ccd_archivos WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("UPDATE crm_sync_dirty_v3 SET fecha_utc = '1999-01-01' WHERE tabla='ccd_archivos' AND fila_id='101'")
        .execute(&pools.source).await.unwrap();
    engine
        .run_incremental_sync(&[], 1, 60, false, false)
        .await
        .unwrap();
    assert!(
        DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
            .await
            .unwrap()
            .is_empty()
    );

    // Probar SET NULL: eliminar pagos_lotes (101) y users (101 -> bloqueos CASCADE + asignar_clientes/ccd_cliente_cuenta SET NULL)
    sqlx::query("DELETE FROM pagos_lotes WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM users WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    engine
        .run_incremental_sync(&[], 1, 60, false, false)
        .await
        .unwrap();
    assert!(
        DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn cdc16_05_least_privilege_consumer_ack_v3_and_concurrency() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    let root_src =
        MySqlPool::connect("mysql://root:root_source_pass@127.0.0.1:13306/kp_crm_cdc16_testing")
            .await
            .unwrap();
    let user_name = format!("cdc16_cons_{}", &Uuid::new_v4().simple().to_string()[..8]);
    let pass = "ConsPassV3_123!";
    sqlx::query(&format!(
        "CREATE USER '{user_name}'@'%' IDENTIFIED BY '{pass}'"
    ))
    .execute(&root_src)
    .await
    .unwrap();
    for t in CrmTable::all_in_dependency_order() {
        let cols = t
            .replicated_columns()
            .iter()
            .map(|c| format!("`{c}`"))
            .collect::<Vec<_>>()
            .join(",");
        sqlx::query(&format!(
            "GRANT SELECT ({cols}) ON kp_crm_cdc16_testing.`{}` TO '{user_name}'@'%'",
            t.table_name()
        ))
        .execute(&root_src)
        .await
        .unwrap();
    }
    sqlx::query(&format!(
        "GRANT SELECT ON kp_crm_cdc16_testing.crm_sync_dirty_v3 TO '{user_name}'@'%'"
    ))
    .execute(&root_src)
    .await
    .unwrap();
    sqlx::query(&format!(
        "GRANT SELECT ON kp_crm_cdc16_testing.crm_sync_state_v3 TO '{user_name}'@'%'"
    ))
    .execute(&root_src)
    .await
    .unwrap();
    sqlx::query(&format!(
        "GRANT EXECUTE ON PROCEDURE kp_crm_cdc16_testing.crm_sync_ack_batch_v3 TO '{user_name}'@'%'"
    ))
    .execute(&root_src)
    .await
    .unwrap();

    let mut restricted_cfg = cfg.clone();
    restricted_cfg.source_url =
        format!("mysql://{user_name}:{pass}@127.0.0.1:13306/kp_crm_cdc16_testing");
    let r_pools = DbPools::init(&restricted_cfg).await.unwrap();
    // Verificar que DELETE directo está prohibido al consumidor
    assert!(sqlx::query("DELETE FROM crm_sync_dirty_v3 WHERE 1=0")
        .execute(&r_pools.source)
        .await
        .is_err());

    let s = SyncEngine::new(
        r_pools.source.clone(),
        r_pools.target.clone(),
        restricted_cfg,
    )
    .run_incremental_sync(&[], 500, 60, false, false)
    .await
    .unwrap();
    assert_eq!(s.inserts, 16);
    assert_eq!(
        MariaDbCdcV3Reader::new(pools.source.clone())
            .count_pending_v3()
            .await
            .unwrap(),
        0
    );

    // Concurrencia ACK v3: reemplazo concurrente devuelve Superseded y conserva revisión nueva
    sqlx::query("UPDATE migrations SET batch = 2 WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    let reader = MariaDbCdcV3Reader::new(pools.source.clone());
    let snap = reader
        .fetch_snapshot_batch_v3(10, &pools.target, &cfg.target_schema)
        .await
        .unwrap();
    let mut writer_tx = pools.source.begin().await.unwrap();
    sqlx::query("UPDATE migrations SET batch = 3 WHERE id = 101")
        .execute(&mut *writer_tx)
        .await
        .unwrap();
    let reader_clone = MariaDbCdcV3Reader::new(pools.source.clone());
    let ep = snap.state.epoch.clone();
    let recs = snap.records.clone();
    let ack_handle =
        tokio::spawn(async move { reader_clone.acknowledge_batch_v3(&ep, &recs).await });
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    writer_tx.commit().await.unwrap();
    let outcomes = ack_handle.await.unwrap().unwrap();
    assert_eq!(outcomes[0].resolution, AckResolution::Superseded);
    assert_eq!(reader.count_pending_v3().await.unwrap(), 1);

    let _ = sqlx::query(&format!("DROP USER IF EXISTS '{user_name}'@'%'"))
        .execute(&root_src)
        .await;
}

#[tokio::test]
async fn cdc16_06_bootstrap_concurrent_snapshot_and_reconciliation() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // Dejar dirty con marca inicial antes de bootstrap
    let boot = BootstrapEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    let dry = boot.run_bootstrap(10, true).await.unwrap();
    assert_eq!(dry.total_rows, 16);
    let cnt_before: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.users",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("cnt");
    assert_eq!(cnt_before, 0, "Dry-run no debe escribir en destino");

    let applied = boot.run_bootstrap(10, false).await.unwrap();
    assert_eq!(applied.total_rows, 16);
    assert_eq!(applied.table_hashes.len(), 18);

    // Cambios concurrentes después de bootstrap (insert, update, pk move, delete)
    sqlx::query("INSERT INTO migrations (id, migration, batch) VALUES (102, 'conc_ins', 1)")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE clientes_cuentas SET deuda_total = '55.55', updated_at = updated_at WHERE id = 101",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query("UPDATE notifications SET id = 'AVISO-😀' WHERE id = 'Avisó-😀'")
        .execute(&pools.source)
        .await
        .unwrap();
    // Fila idéntica a baseline -> persistirá NO_OP
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    let s = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(s.inserts, 1);
    assert_eq!(s.updates, 2);
    assert!(s.no_ops >= 13);

    // Verificar NO_OP persistido en kp_control_v16_test
    let noop_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.crm_sync_cdc_revisions WHERE accion = 'NO_OP' AND confirmed_to_source = 1",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("cnt");
    assert!(noop_cnt >= 13);

    // Reconciliación completa de las 16 tablas: paridad de hashes deterministas
    let rec = ReconciliationEngine::new(
        pools.source.clone(),
        pools.target.clone(),
        cfg.target_schema.clone(),
        cfg.control_db.clone(),
        cfg.source_db_name.clone(),
        cfg.periodo_activo,
    );
    let dry_rec = rec.reconcile_manifest_v3(100, false, true).await.unwrap();
    assert_eq!(dry_rec.len(), 18);
    for st in &dry_rec {
        assert!(
            st.hashes_match,
            "Hash determinista debe coincidir en tabla {}",
            st.table_name
        );
    }

    // Inyectar deriva en destino (valor monetario distinto + sobrante) y reparar por reconciliación
    sqlx::query(&format!(
        "UPDATE `{}`.pagos SET monto_pagado = '1.00' WHERE id = 101",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.migrations (id, migration, batch) VALUES (999, 'extra', 1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    let diff_rec = rec.reconcile_manifest_v3(100, true, true).await.unwrap();
    assert!(
        !diff_rec
            .iter()
            .find(|s| s.table_name == "pagos")
            .unwrap()
            .hashes_match
    );
    assert_eq!(
        diff_rec
            .iter()
            .find(|s| s.table_name == "migrations")
            .unwrap()
            .deletes,
        1
    );

    let repaired = rec.reconcile_manifest_v3(100, true, false).await.unwrap();
    assert!(repaired
        .iter()
        .all(|s| s.updates + s.inserts + s.deletes <= 1));
    let final_rec = rec.reconcile_manifest_v3(100, false, true).await.unwrap();
    for st in &final_rec {
        assert!(
            st.hashes_match,
            "Reconciliación debe restaurar paridad exacta de SHA-256 en {}",
            st.table_name
        );
    }
}

#[cfg(feature = "test-fault-injection")]
struct FaultEnvGuard;

#[cfg(feature = "test-fault-injection")]
impl FaultEnvGuard {
    fn set(point: &str, mode: &str) -> Self {
        std::env::set_var("KP_SYNC_TEST_FAULT_POINT", point);
        std::env::set_var("KP_SYNC_TEST_FAULT_MODE", mode);
        Self
    }
    fn clear(&self) {
        std::env::remove_var("KP_SYNC_TEST_FAULT_POINT");
        std::env::remove_var("KP_SYNC_TEST_FAULT_MODE");
    }
}

#[cfg(feature = "test-fault-injection")]
impl Drop for FaultEnvGuard {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn cdc16_07_fault_injection_commit_ack_recovery_and_abandoned_runs() {
    let (broad_cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // 1. Verificar que usuarios privilegiados (root / kp_sync_source / kp_sync_target) NO pueden entrar en laboratorio de fallos
    let mut rejected_cfg = broad_cfg.clone();
    rejected_cfg.environment = "integration_test".into();
    let rejected_engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), rejected_cfg);
    {
        let _guard = FaultEnvGuard::set("before_target_commit", "error");
        let err = rejected_engine
            .run_incremental_sync(&[], 500, 30, false, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Lab isolation rejected"),
            "Debe rechazar credenciales amplias en laboratorio: {err}"
        );
    }

    // 2. Construir par restringido kp_lab_v16 <-> kp_sync_pilot_v16 en integration_test
    let mut lab_cfg = broad_cfg.clone();
    lab_cfg.environment = "integration_test".into();
    lab_cfg.source_url = std::env::var("KP_CDC16_LAB_SOURCE_URL").unwrap_or_else(|_| {
        "mysql://kp_lab_v16:lab_v16_fixture_only@127.0.0.1:13306/kp_crm_cdc16_testing".into()
    });
    lab_cfg.target_url = std::env::var("KP_CDC16_LAB_TARGET_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_pilot_v16:pilot_v16_secret_pass@127.0.0.1:23306/kp_crm_replica_v16_test"
            .into()
    });
    let lab_pools = DbPools::init(&lab_cfg).await.unwrap();

    // Bootstrap baseline inicial con par restringido
    BootstrapEngine::new(
        lab_pools.source.clone(),
        lab_pools.target.clone(),
        lab_cfg.clone(),
    )
    .run_bootstrap(100, false)
    .await
    .unwrap();

    let lab_engine = SyncEngine::new(
        lab_pools.source.clone(),
        lab_pools.target.clone(),
        lab_cfg.clone(),
    );
    let reader = MariaDbCdcV3Reader::new(lab_pools.source.clone());

    // Drenar dirty previo al bootstrap como NO_OP para partir desde cola limpia
    let drain = lab_engine
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(drain.no_ops, 16);
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    // 3. Fallo BeforeTargetCommit: rollback íntegro sin tocar destino ni ACK
    sqlx::query("UPDATE clientes_cuentas SET deuda_total = '777.88', updated_at = updated_at WHERE id = 101")
        .execute(&lab_pools.source)
        .await
        .unwrap();
    {
        let _guard = FaultEnvGuard::set("before_target_commit", "error");
        let err = lab_engine
            .run_incremental_sync(&[], 500, 30, false, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("before_target_commit"), "{err}");
    }
    let deuda_before: String = sqlx::query(&format!(
        "SELECT CAST(deuda_total AS CHAR) AS d FROM `{}`.clientes_cuentas WHERE id = 101",
        lab_cfg.target_schema
    ))
    .fetch_one(&lab_pools.target)
    .await
    .unwrap()
    .get("d");
    assert_ne!(
        deuda_before, "777.88",
        "Rollback antes de COMMIT debe preservar valor previo"
    );
    assert_eq!(reader.count_pending_v3().await.unwrap(), 1);

    // Recuperación limpia tras BeforeTargetCommit
    let rec1 = lab_engine
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(rec1.updates, 1);
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    // 4. Fallo AfterTargetCommitBeforeAck: destino comprometido, recibo pending_to_source, dirty sigue pendiente
    sqlx::query("UPDATE clientes_cuentas SET deuda_total = '888.99', updated_at = updated_at WHERE id = 101")
        .execute(&lab_pools.source)
        .await
        .unwrap();
    {
        let _guard = FaultEnvGuard::set("after_target_commit_before_ack", "error");
        let err = lab_engine
            .run_incremental_sync(&[], 500, 30, false, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("after_target_commit_before_ack"), "{err}");
    }
    let deuda_after_commit: String = sqlx::query(&format!(
        "SELECT CAST(deuda_total AS CHAR) AS d FROM `{}`.clientes_cuentas WHERE id = 101",
        lab_cfg.target_schema
    ))
    .fetch_one(&lab_pools.target)
    .await
    .unwrap()
    .get("d");
    assert_eq!(deuda_after_commit, "888.99");
    assert_eq!(reader.count_pending_v3().await.unwrap(), 1);
    let unconf_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.crm_sync_cdc_revisions WHERE confirmed_to_source = 0",
        lab_cfg.control_db
    ))
    .fetch_one(&lab_pools.target)
    .await
    .unwrap()
    .get("cnt");
    assert_eq!(unconf_cnt, 1);

    // Recuperación automática COMMIT-ACK en la siguiente ejecución
    let rec2 = lab_engine
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(rec2.updates + rec2.inserts + rec2.deletes, 0);
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);
    let unconf_after: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.crm_sync_cdc_revisions WHERE confirmed_to_source = 0",
        lab_cfg.control_db
    ))
    .fetch_one(&lab_pools.target)
    .await
    .unwrap()
    .get("cnt");
    assert_eq!(unconf_after, 0);

    // 5. Fallo AfterAckBeforeLocalResolution + cierre de corridas huérfanas ('running' viejas)
    let stale_run = Uuid::new_v4().to_string();
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_runs (run_id, modo, estado, is_dry_run, started_at_utc, detalles_json) VALUES (?, 'cdc', 'running', 0, DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 2 HOUR), JSON_OBJECT('source', ?))",
        lab_cfg.control_db
    ))
    .bind(&stale_run)
    .bind(&lab_cfg.source_db_name)
    .execute(&lab_pools.target)
    .await
    .unwrap();

    sqlx::query("UPDATE clientes_cuentas SET deuda_total = '999.11', updated_at = updated_at WHERE id = 101")
        .execute(&lab_pools.source)
        .await
        .unwrap();
    {
        let _guard = FaultEnvGuard::set("after_ack_before_local_resolution", "error");
        let err = lab_engine
            .run_incremental_sync(&[], 500, 30, false, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("after_ack_before_local_resolution"), "{err}");
    }
    // Origen ya limpió dirty tras ACK remoto, pero recibo local quedó sin resolver
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);
    let unconf_mid: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.crm_sync_cdc_revisions WHERE confirmed_to_source = 0",
        lab_cfg.control_db
    ))
    .fetch_one(&lab_pools.target)
    .await
    .unwrap()
    .get("cnt");
    assert_eq!(unconf_mid, 1);

    // Siguiente ejecución resuelve ACK idempotente remoto ('superseded'/absent) sin reprocesar la fila
    let rec3 = lab_engine
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(rec3.updates + rec3.inserts + rec3.deletes, 0);

    let unconf_end: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.crm_sync_cdc_revisions WHERE confirmed_to_source = 0",
        lab_cfg.control_db
    ))
    .fetch_one(&lab_pools.target)
    .await
    .unwrap()
    .get("cnt");
    assert_eq!(unconf_end, 0);

    let stale_estado: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.crm_sync_runs WHERE run_id = ?",
        lab_cfg.control_db
    ))
    .bind(&stale_run)
    .fetch_one(&lab_pools.target)
    .await
    .unwrap()
    .get("estado");
    assert_eq!(stale_estado, "failed");
}

#[tokio::test]
async fn cdc16_08_reassignment_before_old_parent_delete_batch_one() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // Padres adicionales (202 y 204) + hijos que serán reasignados antes de eliminar al antiguo padre
    sqlx::query("INSERT INTO users (id,name,email,role,password,remember_token) VALUES (202,'Nuevo User','u202@example.test','asesor','pw','tok')")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO pagos_lotes (id,archivo,usuario_id) VALUES (202,'lote202.csv',202),(203,'lote203.csv',101),(204,'lote204.csv',202)")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO promesas_pago (id,numdoc,fecha_promesa,monto,user_id) VALUES (202,'00012345','2026-02-01','88.00',202)")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO pagos (id,lote_id,numdoc,operacion,monto_pagado) VALUES (301,203,'00012345','000007','44.00')")
        .execute(&pools.source).await.unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    // Caso A: Reasignar hijos SET NULL (pagos.101 -> lote 202) y CASCADE (cliente_bloqueos.101 -> user 202, promesa_cuotas.101 -> promesa 202)
    // y eliminar antiguos padres (pagos_lotes 101, users 101, promesas_pago 101), forzando batch=1 a elegir primero las eliminaciones de padres.
    sqlx::query("UPDATE pagos SET lote_id = 202, monto_pagado = '55.55', updated_at = updated_at WHERE id = 101")
        .execute(&pools.source).await.unwrap();
    sqlx::query("UPDATE cliente_bloqueos SET user_id = 202, motivo = 'reasignado', updated_at = updated_at WHERE id = 101")
        .execute(&pools.source).await.unwrap();
    sqlx::query(
        "UPDATE promesa_cuotas SET promesa_id = 202, updated_at = updated_at WHERE id = 101",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    // Desacoplar resto de FKs sobre users/promesas_pago 101 para permitir DELETE limpio en origen
    sqlx::query("UPDATE asignar_clientes SET solicitante_user_id=202, asesor_destino_user_id=202, aprobado_por_user_id=202 WHERE id=101")
        .execute(&pools.source).await.unwrap();
    sqlx::query("UPDATE ccd_cliente_cuenta SET confirmado_por_user_id=202 WHERE id=101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("UPDATE promesas_pago SET user_id=202, pre_aprobado_por=202, aprobado_por=202, rechazado_por=202 WHERE id=101")
        .execute(&pools.source).await.unwrap();
    sqlx::query("DELETE FROM promesas_pago WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM pagos_lotes WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM users WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();

    sqlx::query("UPDATE crm_sync_dirty_v3 SET fecha_utc = '1999-01-01 00:00:00.000000' WHERE (tabla='pagos_lotes' AND fila_id='101') OR (tabla='promesas_pago' AND fila_id='101') OR (tabla='users' AND fila_id='101')")
        .execute(&pools.source).await.unwrap();

    let reader = MariaDbCdcV3Reader::new(pools.source.clone());
    loop {
        let state = reader.get_state_v3().await.unwrap();
        let snap = reader
            .fetch_snapshot_batch_v3(1, &pools.target, &cfg.target_schema)
            .await
            .unwrap();
        if snap.records.is_empty() {
            break;
        }
        let res = BatchProcessor::process_v3_snapshot_batch(
            &pools.target,
            &cfg.target_schema,
            &cfg.control_db,
            &cfg.source_db_name,
            &snap,
            Uuid::new_v4(),
            cfg.periodo_activo,
            false,
        )
        .await
        .unwrap();

        let violations =
            DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
                .await
                .unwrap();
        assert!(violations.is_empty(), "Violación batch=1: {:?}", violations);

        // Ningún hijo reasignado debe haber sido nulificado ni eliminado transitoriamente en ningún COMMIT
        let pago_lote: Option<u64> = sqlx::query(&format!(
            "SELECT lote_id FROM `{}`.pagos WHERE id = 101",
            cfg.target_schema
        ))
        .fetch_one(&pools.target)
        .await
        .unwrap()
        .get("lote_id");
        assert!(
            matches!(pago_lote, Some(101) | Some(202)),
            "pagos.101 no debe nulificarse transitoriamente: {:?}",
            pago_lote
        );

        let bloq_uid: u64 = sqlx::query(&format!(
            "SELECT user_id FROM `{}`.cliente_bloqueos WHERE id = 101",
            cfg.target_schema
        ))
        .fetch_one(&pools.target)
        .await
        .unwrap()
        .get("user_id");
        assert!(matches!(bloq_uid, 101 | 202));

        let cuota_pid: u64 = sqlx::query(&format!(
            "SELECT promesa_id FROM `{}`.promesa_cuotas WHERE id = 101",
            cfg.target_schema
        ))
        .fetch_one(&pools.target)
        .await
        .unwrap()
        .get("promesa_id");
        assert!(matches!(cuota_pid, 101 | 202));

        let outcomes = reader
            .acknowledge_batch_v3(&state.epoch, &res.confirmed_revisions)
            .await
            .unwrap();
        let resolutions: Vec<AckResolution> = outcomes.iter().map(|o| o.resolution).collect();
        AuditLogger::mark_batch_ack_resolution_v3(
            &pools.target,
            &cfg.control_db,
            &cfg.source_db_name,
            &state.epoch,
            &res.confirmed_revisions,
            &resolutions,
        )
        .await
        .unwrap();
    }

    let final_pago_lote: Option<u64> = sqlx::query(&format!(
        "SELECT lote_id FROM `{}`.pagos WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("lote_id");
    assert_eq!(final_pago_lote, Some(202));
    let final_bloq_uid: u64 = sqlx::query(&format!(
        "SELECT user_id FROM `{}`.cliente_bloqueos WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("user_id");
    assert_eq!(final_bloq_uid, 202);
    let final_cuota_pid: u64 = sqlx::query(&format!(
        "SELECT promesa_id FROM `{}`.promesa_cuotas WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("promesa_id");
    assert_eq!(final_cuota_pid, 202);

    // Caso B: Hijo reasignado SIN su fila dirty en cola (solo queda DELETE pagos_lotes 203 en dirty_v3)
    sqlx::query("UPDATE pagos SET lote_id = 204, updated_at = updated_at WHERE id = 301")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM pagos_lotes WHERE id = 203")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM crm_sync_dirty_v3 WHERE tabla = 'pagos' AND fila_id = '301'")
        .execute(&pools.source)
        .await
        .unwrap();

    engine
        .run_incremental_sync(&[], 1, 60, false, false)
        .await
        .unwrap();

    let pago301_lote: Option<u64> = sqlx::query(&format!(
        "SELECT lote_id FROM `{}`.pagos WHERE id = 301",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("lote_id");
    assert_eq!(
        pago301_lote,
        Some(204),
        "Cierre debe descubrir pagos.301 en destino y preservar reasignación a lote 204"
    );

    // Defensa en profundidad: un snapshot sintético sin inspección individual de hijos debe fallar cerrado
    sqlx::query("DELETE FROM pagos_lotes WHERE id = 204")
        .execute(&pools.source)
        .await
        .unwrap();
    let mut bad_snap = reader
        .fetch_snapshot_batch_v3(10, &pools.target, &cfg.target_schema)
        .await
        .unwrap();
    bad_snap.inspected_children.clear();
    bad_snap.dependent_child_keys.clear();
    bad_snap
        .records
        .retain(|r| r.tabla == "pagos_lotes" && r.key == CdcKey::uint(204));
    let err = BatchProcessor::process_v3_snapshot_batch(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.source_db_name,
        &bad_snap,
        Uuid::new_v4(),
        cfg.periodo_activo,
        false,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("no fue inspeccionado en snapshot de origen"),
        "Debe fallar cerrado sin inspección individual: {err}"
    );
}

#[tokio::test]
async fn cdc16_09_fanout_over_500_set_null_and_cascade_integrity() {
    let (cfg, pools) = reset_cdc16_env().await;
    sqlx::query("INSERT INTO users (id,name,email,role,password) VALUES (1,'User1','u1@t.test','asesor','pw')")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO pagos_lotes (id,archivo,usuario_id) VALUES (301,'fanout301.csv',1),(302,'fanout302.csv',1)")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO promesas_pago (id,numdoc,fecha_promesa,monto,user_id) VALUES (301,'00012345','2026-01-01','100.00',1),(302,'00012345','2026-01-02','200.00',1)")
        .execute(&pools.source).await.unwrap();

    for base in (0..650usize).step_by(325) {
        let p_vals: Vec<String> = (1..=325)
            .map(|i| format!("({},301,'00012345','000007','10.00')", base + i))
            .collect();
        sqlx::query(&format!(
            "INSERT INTO pagos (id,lote_id,numdoc,operacion,monto_pagado) VALUES {}",
            p_vals.join(",")
        ))
        .execute(&pools.source)
        .await
        .unwrap();

        let c_vals: Vec<String> = (1..=325)
            .map(|i| format!("({},301,{},'2026-02-01','20.00')", base + i, base + i))
            .collect();
        sqlx::query(&format!(
            "INSERT INTO promesa_cuotas (id,promesa_id,nro,fecha,monto) VALUES {}",
            c_vals.join(",")
        ))
        .execute(&pools.source)
        .await
        .unwrap();
    }

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 120, false, false)
        .await
        .unwrap();

    // Reasignar 5 hijos con ID > 500 antes de eliminar al antiguo padre 301
    sqlx::query(
        "UPDATE pagos SET lote_id = 302, monto_pagado = '999.75' WHERE id BETWEEN 601 AND 605",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE promesa_cuotas SET promesa_id = 302, monto = '888.25' WHERE id BETWEEN 601 AND 605",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query("DELETE FROM pagos_lotes WHERE id = 301")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM promesas_pago WHERE id = 301")
        .execute(&pools.source)
        .await
        .unwrap();

    // Forzar eliminación padre primero con batch_size=1
    sqlx::query("UPDATE crm_sync_dirty_v3 SET fecha_utc = '1999-01-01 00:00:00.000000' WHERE (tabla='pagos_lotes' AND fila_id='301') OR (tabla='promesas_pago' AND fila_id='301')")
        .execute(&pools.source).await.unwrap();

    engine
        .run_incremental_sync(&[], 1, 180, false, false)
        .await
        .unwrap();

    assert_eq!(
        MariaDbCdcV3Reader::new(pools.source.clone())
            .count_pending_v3()
            .await
            .unwrap(),
        0
    );
    let null_pagos: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.pagos WHERE lote_id IS NULL",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    let moved_pagos: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.pagos WHERE lote_id = 302 AND monto_pagado = 999.75",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(null_pagos, 645);
    assert_eq!(moved_pagos, 5);

    let total_cuotas: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.promesa_cuotas",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    let moved_cuotas: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.promesa_cuotas WHERE promesa_id = 302 AND monto = 888.25",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(total_cuotas, 5);
    assert_eq!(moved_cuotas, 5);
    assert!(
        DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn cdc16_10_full_column_audit_first_before_last_after_images() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    sqlx::query("UPDATE promesas_pago SET cuota_dia = 15, nota = 'nota-v0', nota_preaprobacion = 'pre-v0', nota_aprobacion = 'aprob-v0', nota_rechazo = 'rech-v0' WHERE id = 101")
        .execute(&pools.source).await.unwrap();
    sqlx::query("UPDATE cliente_bloqueos SET motivo = 'bloqueo-completo-v0' WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    // Compartir un mismo run_id entre dos lotes consecutivos para verificar primera imagen anterior y última posterior
    let run_id = Uuid::new_v4();
    let reader = MariaDbCdcV3Reader::new(pools.source.clone());

    sqlx::query("UPDATE promesas_pago SET cuota_dia = 22, nota_rechazo = 'rech-v1' WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    let s1 = reader
        .fetch_snapshot_batch_v3(50, &pools.target, &cfg.target_schema)
        .await
        .unwrap();
    let r1 = BatchProcessor::process_v3_snapshot_batch(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.source_db_name,
        &s1,
        run_id,
        cfg.periodo_activo,
        false,
    )
    .await
    .unwrap();
    reader
        .acknowledge_batch_v3(&s1.state.epoch, &r1.confirmed_revisions)
        .await
        .unwrap();

    sqlx::query("UPDATE promesas_pago SET cuota_dia = 28, nota_rechazo = 'rech-v2' WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    // También disparar efecto CASCADE y SET NULL en la misma corrida (delete users 101 tras reasignar FKs RESTRICT/etc.)
    sqlx::query("UPDATE ccd_cliente_cuenta SET confirmado_por_user_id = NULL WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM users WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();

    let s2 = reader
        .fetch_snapshot_batch_v3(50, &pools.target, &cfg.target_schema)
        .await
        .unwrap();
    let r2 = BatchProcessor::process_v3_snapshot_batch(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.source_db_name,
        &s2,
        run_id,
        cfg.periodo_activo,
        false,
    )
    .await
    .unwrap();
    reader
        .acknowledge_batch_v3(&s2.state.epoch, &r2.confirmed_revisions)
        .await
        .unwrap();

    // Verificar todas las 27 columnas autorizadas de promesas_pago, primera imagen anterior (v0) y última posterior (v2 + SET NULL)
    let prom_audit = sqlx::query(&format!(
        "SELECT accion, alcance_anterior, alcance_nuevo FROM `{}`.crm_sync_cambios WHERE run_id = ? AND tabla = 'promesas_pago' AND fila_id = '101'",
        cfg.control_db
    ))
    .bind(run_id.to_string())
    .fetch_one(&pools.target)
    .await
    .unwrap();
    let ant: serde_json::Value = prom_audit.get("alcance_anterior");
    let nue: serde_json::Value = prom_audit.get("alcance_nuevo");
    let expected_prom_cols = CrmTable::PromesasPago.replicated_columns();
    assert_eq!(ant.as_object().unwrap().len(), expected_prom_cols.len());
    assert_eq!(nue.as_object().unwrap().len(), expected_prom_cols.len());
    for col in expected_prom_cols {
        assert!(
            ant.as_object().unwrap().contains_key(*col),
            "Falta {col} en alcance_anterior"
        );
        assert!(
            nue.as_object().unwrap().contains_key(*col),
            "Falta {col} en alcance_nuevo"
        );
    }
    assert_eq!(ant["nota_rechazo"], "rech-v0");
    assert_eq!(ant["cuota_dia"], 15);
    assert_eq!(ant["user_id"], 101);
    assert_eq!(nue["nota_rechazo"], "rech-v2");
    assert_eq!(nue["cuota_dia"], 28);
    assert!(nue["user_id"].is_null());

    // Verificar auditoría de cliente_bloqueos eliminado con todas sus columnas autorizadas
    let bloq_audit = sqlx::query(&format!(
        "SELECT accion, alcance_anterior, alcance_nuevo FROM `{}`.crm_sync_cambios WHERE run_id = ? AND tabla = 'cliente_bloqueos' AND fila_id = '101'",
        cfg.control_db
    ))
    .bind(run_id.to_string())
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(bloq_audit.get::<String, _>("accion"), "DELETE");
    let bant: serde_json::Value = bloq_audit.get("alcance_anterior");
    assert_eq!(
        bant.as_object().unwrap().len(),
        CrmTable::ClienteBloqueos.replicated_columns().len()
    );
    assert_eq!(bant["motivo"], "bloqueo-completo-v0");
    assert!(bloq_audit
        .try_get::<Option<serde_json::Value>, _>("alcance_nuevo")
        .unwrap()
        .is_none());

    // Verificar exclusión estricta de columnas sensibles en toda la tabla de auditoría
    let leaks: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_cambios WHERE JSON_CONTAINS_PATH(alcance_anterior, 'one', '$.password', '$.remember_token', '$.email_verified_at', '$.data') OR JSON_CONTAINS_PATH(alcance_nuevo, 'one', '$.password', '$.remember_token', '$.email_verified_at', '$.data')",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(leaks, 0);
}

#[tokio::test]
async fn cdc16_11_assignment_update_user_with_thousands_children_no_false_expansion() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // Insertar 2,500 asignaciones adicionales asociadas al usuario 101 y cuenta 101
    for chunk_start in (1000u64..3500u64).step_by(500) {
        let mut values = Vec::with_capacity(500);
        for id in chunk_start..(chunk_start + 500) {
            values.push(format!(
                "({id},'00012345','000007',101,101,101,101,'2026-01-01 09:00:00')"
            ));
        }
        let sql = format!(
            "INSERT INTO asignar_clientes (id,numdoc,operacion,cliente_cuenta_id,solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id,fecha_solicitud) VALUES {}",
            values.join(",")
        );
        sqlx::query(&sql).execute(&pools.source).await.unwrap();
    }

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 1000, 180, false, false)
        .await
        .unwrap();

    // Limpiar la revisión única de un solo registro en asignar_clientes tras estabilizar el grafo
    let reader = MariaDbCdcV3Reader::new(pools.source.clone());
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    sqlx::query("UPDATE asignar_clientes SET estado = 'rechazada' WHERE id = 1000")
        .execute(&pools.source)
        .await
        .unwrap();

    let snapshot = reader
        .fetch_snapshot_batch_v3(500, &pools.target, &cfg.target_schema)
        .await
        .unwrap();

    assert_eq!(snapshot.records.len(), 1);
    assert_eq!(
        snapshot.graph_metrics.confirmed_absences, 0,
        "Un UPDATE de asignación con padre existente no debe producir ausencias confirmadas"
    );
    assert!(
        snapshot.inspected_children.is_empty(),
        "No deben inspeccionarse los miles de hijos de users(101) ni clientes_cuentas(101)"
    );
    assert!(
        !snapshot
            .dependent_child_keys
            .iter()
            .any(|(t, _)| *t == CrmTable::AsignarClientes),
        "Ningún hijo de asignar_clientes debe agregarse por expansión falsa"
    );
    assert!(snapshot.dependent_child_keys.len() <= 2);
    assert!(
        snapshot.graph_metrics.queried_keys <= 4,
        "Solo deben consultarse la asignación y sus padres directos, queried_keys={}",
        snapshot.graph_metrics.queried_keys
    );
    assert!(
        snapshot.graph_metrics.queries <= 12,
        "No debe explotar el número de consultas por padre existente (9 consultas esperadas vs miles sin el hotfix), queries={}",
        snapshot.graph_metrics.queries
    );
    assert!(snapshot.source_rows.len() <= 3);

    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    let target_estado: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.asignar_clientes WHERE id = 1000",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(target_estado, "rechazada");

    let target_count: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignar_clientes",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(target_count, 2501);
}

#[tokio::test]
async fn cdc16_12_account_update_ccd_children_no_false_expansion() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // Agregar 500 filas ccd_clientes y 500 hijos en ccd_cliente_cuenta vinculados a clientes_cuentas(101)
    let mut ccd_cli_values = Vec::with_capacity(500);
    let mut ccd_cc_values = Vec::with_capacity(500);
    for id in 2000u64..2500u64 {
        ccd_cli_values.push(format!("({id},'00012345','cli_{id}.pdf',101)"));
        ccd_cc_values.push(format!("({id},{id},101,101)"));
    }
    sqlx::query(&format!(
        "INSERT INTO ccd_clientes (id,numdoc,pdf,ccd_archivo_id) VALUES {}",
        ccd_cli_values.join(",")
    ))
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO ccd_cliente_cuenta (id,ccd_cliente_id,cliente_cuenta_id,confirmado_por_user_id) VALUES {}",
        ccd_cc_values.join(",")
    ))
    .execute(&pools.source)
    .await
    .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 1000, 120, false, false)
        .await
        .unwrap();

    let reader = MariaDbCdcV3Reader::new(pools.source.clone());
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    sqlx::query(
        "UPDATE clientes_cuentas SET nombre = 'Cuenta Actualizada Sin Expansion' WHERE id = 101",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let snapshot = reader
        .fetch_snapshot_batch_v3(500, &pools.target, &cfg.target_schema)
        .await
        .unwrap();

    assert_eq!(snapshot.records.len(), 1);
    assert_eq!(snapshot.graph_metrics.confirmed_absences, 0);
    assert_eq!(snapshot.graph_metrics.queried_keys, 1);
    assert_eq!(snapshot.graph_metrics.expanded_dependencies, 0);
    assert!(snapshot.inspected_children.is_empty());
    assert!(snapshot.dependent_child_keys.is_empty());
    assert!(
        !snapshot
            .source_rows
            .keys()
            .any(|(t, _)| t == "ccd_cliente_cuenta"),
        "Un UPDATE de clientes_cuentas existente nunca debe expandir ni leer ccd_cliente_cuenta"
    );

    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    let updated_name: String = sqlx::query(&format!(
        "SELECT nombre FROM `{}`.clientes_cuentas WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(updated_name, "Cuenta Actualizada Sin Expansion");
}

#[tokio::test]
async fn cdc16_13_real_multilevel_delete_and_graph_metrics() {
    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // Agregar ramas para validar CASCADE (promesas_pago -> promesa_cuotas / promesa_operaciones),
    // RESTRICT (ccd_archivos -> ccd_clientes -> ccd_cliente_cuenta) y SET NULL (ccd_archivos -> ccd_clientes)
    sqlx::query(
        "INSERT INTO ccd_archivos (id,disk,path,sha256,size_bytes,mime_type,nombre_original,verified_at) VALUES (201,'fixture','fixture/second.pdf',REPEAT('a',64),1024,'application/pdf','second.pdf','2026-01-01 12:00:00')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO ccd_clientes (id,numdoc,pdf,ccd_archivo_id) VALUES (201,'00012345','second.pdf',201)",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO ccd_cliente_cuenta (id,ccd_cliente_id,cliente_cuenta_id,confirmado_por_user_id) VALUES (201,201,101,101)",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO promesas_pago (id,numdoc,fecha_promesa,monto,user_id,aprobado_por,pre_aprobado_por,rechazado_por) VALUES (201,'00012345','2026-01-01','50.00',101,101,101,101)",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO promesa_cuotas (id,promesa_id,nro,fecha,monto) VALUES (201,201,1,'2026-01-01','25.00')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO promesa_operaciones (id,promesa_id,operacion) VALUES (201,201,'000007')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 120, false, false)
        .await
        .unwrap();

    // Eliminar en origen respetando RESTRICT y disparando CASCADE / SET NULL
    sqlx::query("DELETE FROM ccd_cliente_cuenta WHERE id = 201")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM ccd_clientes WHERE id = 201")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM ccd_archivos WHERE id = 201")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM promesas_pago WHERE id = 201")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM pagos_lotes WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();

    let reader = MariaDbCdcV3Reader::new(pools.source.clone());
    let snapshot = reader
        .fetch_snapshot_batch_v3(500, &pools.target, &cfg.target_schema)
        .await
        .unwrap();

    assert!(snapshot.graph_metrics.confirmed_absences >= 5);
    assert!(snapshot.graph_metrics.scheduled_keys >= snapshot.graph_metrics.queried_keys);
    assert!(snapshot.graph_metrics.queries >= 5);
    assert!(
        snapshot
            .inspected_children
            .contains(&("ccd_cliente_cuenta".to_string(), CdcKey::uint(201))),
        "Eliminación real de ccd_clientes(201) debe inspeccionar ccd_cliente_cuenta(201)"
    );
    assert!(
        snapshot
            .inspected_children
            .contains(&("ccd_clientes".to_string(), CdcKey::uint(201))),
        "Eliminación real de ccd_archivos(201) debe inspeccionar ccd_clientes(201)"
    );
    assert!(
        snapshot
            .inspected_children
            .contains(&("pagos".to_string(), CdcKey::uint(101))),
        "Eliminación real de pagos_lotes(101) debe inspeccionar pagos(101) (SET NULL)"
    );
    assert!(
        snapshot
            .inspected_children
            .contains(&("promesa_cuotas".to_string(), CdcKey::uint(201))),
        "Eliminación real de promesas_pago(201) debe inspeccionar promesa_cuotas(201) (CASCADE)"
    );
    assert!(
        snapshot
            .inspected_children
            .contains(&("promesa_operaciones".to_string(), CdcKey::uint(201))),
        "Eliminación real de promesas_pago(201) debe inspeccionar promesa_operaciones(201) (CASCADE)"
    );

    engine
        .run_incremental_sync(&[], 500, 120, false, false)
        .await
        .unwrap();
    assert_eq!(reader.count_pending_v3().await.unwrap(), 0);

    let rec = ReconciliationEngine::new(
        pools.source.clone(),
        pools.target.clone(),
        cfg.target_schema.clone(),
        cfg.control_db.clone(),
        cfg.source_db_name.clone(),
        cfg.periodo_activo,
    );
    let report = rec.reconcile_manifest_v3(100, false, true).await.unwrap();
    assert_eq!(report.len(), 18);
    for st in &report {
        assert!(
            st.hashes_match,
            "Debe haber paridad completa en la tabla '{}' tras eliminación multi-nivel",
            st.table_name
        );
    }
}

fn replace_url_host_port(url: &str, new_host_port: std::net::SocketAddr) -> String {
    let at_idx = url.find('@').expect("URL MySQL debe incluir '@'");
    let after_at = &url[at_idx + 1..];
    let slash_rel = after_at.find('/').unwrap_or(after_at.len());
    format!(
        "{}{}{}",
        &url[..at_idx + 1],
        new_host_port,
        &after_at[slash_rel..]
    )
}

async fn spawn_fault_injecting_mysql_proxy(
    upstream: std::net::SocketAddr,
    remaining_drops: std::sync::Arc<std::sync::atomic::AtomicU32>,
    trigger_needle: &'static [u8],
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                break;
            };
            let Ok(server) = TcpStream::connect(upstream).await else {
                drop(client);
                continue;
            };
            let remaining = Arc::clone(&remaining_drops);
            tokio::spawn(async move {
                let (mut cr, mut cw) = tokio::io::split(client);
                let (mut sr, mut sw) = tokio::io::split(server);
                let stop = Arc::new(Notify::new());
                let stop_c2s = Arc::clone(&stop);
                let stop_s2c = Arc::clone(&stop);

                let c2s = tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let mut tls_app_reads: u32 = 0;
                    loop {
                        tokio::select! {
                            _ = stop_c2s.notified() => break,
                            res = cr.read(&mut buf) => {
                                let Ok(n) = res else { break; };
                                if n == 0 { break; }
                                if buf[0] == 0x17 {
                                    tls_app_reads = tls_app_reads.saturating_add(1);
                                }
                                let matched_plain = buf[..n]
                                    .windows(trigger_needle.len())
                                    .any(|w| w == trigger_needle);
                                let matched = matched_plain || tls_app_reads >= 7;
                                let should_drop = if matched {
                                    let mut cur = remaining.load(Ordering::SeqCst);
                                    loop {
                                        if cur == 0 {
                                            break false;
                                        }
                                        match remaining.compare_exchange(
                                            cur,
                                            cur - 1,
                                            Ordering::SeqCst,
                                            Ordering::SeqCst,
                                        ) {
                                            Ok(_) => break true,
                                            Err(actual) => cur = actual,
                                        }
                                    }
                                } else {
                                    false
                                };
                                if should_drop {
                                    stop_c2s.notify_waiters();
                                    let _ = sw.shutdown().await;
                                    break;
                                }
                                if sw.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });

                let s2c = tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    loop {
                        tokio::select! {
                            _ = stop_s2c.notified() => break,
                            res = sr.read(&mut buf) => {
                                let Ok(n) = res else { break; };
                                if n == 0 { break; }
                                if cw.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    stop_s2c.notify_waiters();
                    let _ = cw.shutdown().await;
                });

                let _ = tokio::join!(c2s, s2c);
            });
        }
    });

    (local_addr, handle)
}

#[tokio::test]
async fn cdc16_14_snapshot_disconnect_recovery_and_zero_revision_loss() {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // 1. Dejar solo 1 cambio pendiente sobre clientes_cuentas tras sincronizar el baseline
    let direct_engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    direct_engine
        .run_incremental_sync(&[], 500, 120, false, false)
        .await
        .unwrap();

    sqlx::query(
        "UPDATE clientes_cuentas SET nombre = 'Recuperacion Tras Corte TLS' WHERE id = 101",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let direct_reader = MariaDbCdcV3Reader::new(pools.source.clone());
    let pending_before = direct_reader.count_pending_v3().await.unwrap();
    assert_eq!(pending_before, 1);

    // Resolver dirección upstream de origen para el proxy local de fallas transitorias
    let at_idx = cfg.source_url.find('@').unwrap();
    let after_at = &cfg.source_url[at_idx + 1..];
    let host_port = after_at.split('/').next().unwrap();
    let upstream_addr = tokio::net::lookup_host(host_port)
        .await
        .unwrap()
        .next()
        .unwrap();

    let drops = Arc::new(AtomicU32::new(10));
    let (proxy_addr, proxy_handle) = spawn_fault_injecting_mysql_proxy(
        upstream_addr,
        Arc::clone(&drops),
        b"FROM `clientes_cuentas`",
    )
    .await;

    let mut proxied_cfg = cfg.clone();
    proxied_cfg.source_url = replace_url_host_port(&cfg.source_url, proxy_addr);
    proxied_cfg.source_max_connections = 1;
    proxied_cfg.source_min_connections = 0;
    let proxied_pools = DbPools::init(&proxied_cfg).await.unwrap();

    // 2. Si TODOS los reintentos (3) fallan por corte de conexión, debe abortar sin escrituras ni ACKs
    let revs_before: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_cdc_revisions",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);

    let failing_engine = SyncEngine::new(
        proxied_pools.source.clone(),
        proxied_pools.target.clone(),
        proxied_cfg.clone(),
    );
    let fail_res = failing_engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await;
    assert!(
        fail_res.is_err(),
        "Agotar los 3 intentos de snapshot debe abortar la sincronización limpiamente"
    );

    // Verificar 0 revisiones consumidas y 0 cambios escritos en destino
    assert_eq!(
        direct_reader.count_pending_v3().await.unwrap(),
        pending_before
    );
    let revs_after_fail: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_cdc_revisions",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(revs_after_fail, revs_before);

    let target_name_before: Option<String> = sqlx::query(&format!(
        "SELECT nombre FROM `{}`.clientes_cuentas WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_ne!(
        target_name_before.as_deref(),
        Some("Recuperacion Tras Corte TLS")
    );

    // 3. Configurar 1 único corte transitorio en el intento 1 -> intento 2 abre snapshot nuevo y recupera
    drops.store(1, Ordering::SeqCst);
    let proxied_reader = MariaDbCdcV3Reader::new(proxied_pools.source.clone());
    let recovered_snapshot = proxied_reader
        .fetch_snapshot_batch_v3(500, &proxied_pools.target, &cfg.target_schema)
        .await
        .expect("Debe recuperarse abriendo un snapshot consistente nuevo en el reintento 2");
    assert_eq!(recovered_snapshot.records.len(), 1);
    assert!(
        recovered_snapshot.graph_metrics.retries >= 1,
        "Debe registrar el reintento tras desconexión en snapshot, retries={}",
        recovered_snapshot.graph_metrics.retries
    );

    // Completar sincronización normal y validar paridad e idempotencia total
    failing_engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    assert_eq!(direct_reader.count_pending_v3().await.unwrap(), 0);

    let target_name_after: Option<String> = sqlx::query(&format!(
        "SELECT nombre FROM `{}`.clientes_cuentas WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(
        target_name_after.as_deref(),
        Some("Recuperacion Tras Corte TLS")
    );

    proxy_handle.abort();
}

#[tokio::test]
async fn cdc16_15_rust_prod_02_users_email_backfill_cdc_reconcile_and_exclusions() {
    use kp_crm_sync::sync::UsersEmailBackfill;

    let (cfg, pools) = reset_cdc16_env().await;
    seed_16_graph(&pools.source).await;

    // 1. Sincronizar grafo base y simular usuario existente en réplica con email NULL (pre-backfill)
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 120, false, false)
        .await
        .unwrap();

    sqlx::query(&format!(
        "UPDATE `{}`.users SET email = NULL WHERE id = 101",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 2. Backfill en modo simulación no modifica la réplica
    let dry = UsersEmailBackfill::run(&pools.source, &pools.target, &cfg, 1, true)
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.scanned_source, 1);
    assert_eq!(dry.updated, 1);
    let still_null: Option<String> = sqlx::query(&format!(
        "SELECT email FROM `{}`.users WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert!(still_null.is_none());

    // 3. Backfill real rellena por ID original y reejecución es 100% idempotente
    let applied = UsersEmailBackfill::run(&pools.source, &pools.target, &cfg, 1, false)
        .await
        .unwrap();
    assert_eq!(applied.updated, 1);
    assert_eq!(applied.already_synced, 0);

    let synced_email: Option<String> = sqlx::query(&format!(
        "SELECT email FROM `{}`.users WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(synced_email.as_deref(), Some("cdc16@example.test"));

    let idemp = UsersEmailBackfill::run(&pools.source, &pools.target, &cfg, 1, false)
        .await
        .unwrap();
    assert_eq!(idemp.updated, 0);
    assert_eq!(idemp.already_synced, 1);

    // 4. Nuevo usuario + modificación de correo sincronizados por CDC
    sqlx::query(
        "INSERT INTO users (id,name,email,role,password,remember_token) VALUES (205,'Usuario Nuevo','nuevo205@example.test','asesor','pw-secret','tok-secret')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query("UPDATE users SET email = 'actualizado101@example.test' WHERE id = 101")
        .execute(&pools.source)
        .await
        .unwrap();

    engine
        .run_incremental_sync(&[], 500, 120, false, false)
        .await
        .unwrap();

    let email_101: Option<String> = sqlx::query(&format!(
        "SELECT email FROM `{}`.users WHERE id = 101",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    let email_205: Option<String> = sqlx::query(&format!(
        "SELECT email FROM `{}`.users WHERE id = 205",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(email_101.as_deref(), Some("actualizado101@example.test"));
    assert_eq!(email_205.as_deref(), Some("nuevo205@example.test"));

    // 5. Recuperación ante interrupción parcial del backfill (solo 1 de 2 usuarios pendiente)
    sqlx::query(&format!(
        "UPDATE `{}`.users SET email = NULL WHERE id = 205",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    let resume = UsersEmailBackfill::run(&pools.source, &pools.target, &cfg, 1, false)
        .await
        .unwrap();
    assert_eq!(resume.scanned_source, 2);
    assert_eq!(resume.updated, 1);
    assert_eq!(resume.already_synced, 1);

    // 6. Reconciliación completa (hashes deterministas con users.email) e integridad de relaciones
    let rec = ReconciliationEngine::new(
        pools.source.clone(),
        pools.target.clone(),
        cfg.target_schema.clone(),
        cfg.control_db.clone(),
        cfg.source_db_name.clone(),
        cfg.periodo_activo,
    );
    let report = rec.reconcile_manifest_v3(100, false, true).await.unwrap();
    assert_eq!(report.len(), 18);
    for st in &report {
        assert!(st.hashes_match, "Deriva inesperada en {}", st.table_name);
    }

    // 7. Verificar exclusión estricta de credenciales en esquema y auditoría
    let forbidden_cols: i64 = sqlx::query(
        "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'users' AND COLUMN_NAME IN ('password', 'remember_token', 'email_verified_at')",
    )
    .bind(&cfg.target_schema)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(forbidden_cols, 0);

    let secret_leaks: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_cambios WHERE JSON_CONTAINS_PATH(alcance_anterior, 'one', '$.password', '$.remember_token', '$.email_verified_at', '$.data') OR JSON_CONTAINS_PATH(alcance_nuevo, 'one', '$.password', '$.remember_token', '$.email_verified_at', '$.data')",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(secret_leaks, 0);

    assert!(
        DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Valida la integración CDC v3 de las tablas catálogo `fondos` (padre) y `cosechas_fondos` (hija):
/// 1. Carga inicial (bootstrap) respetando orden topológico `fondos` -> `cosechas_fondos`.
/// 2. Inserción incremental de nueva cosecha en `cosechas_fondos`.
/// 3. Actualización incremental de `fondos`.
/// 4. Eliminación controlada hija -> padre y validación de `ON DELETE RESTRICT` + integridad FK.
#[tokio::test]
async fn cdc16_16_fondos_and_cosechas_fondos_bootstrap_incremental_update_and_fk_order() {
    let (cfg, pools) = reset_cdc16_env().await;

    // Verificar esquema réplica v3 (18 tablas / 211 cols, sin UNIQUE secundarios)
    DatabaseService::verify_replica_v3_schema(&pools.target, &cfg.target_schema)
        .await
        .unwrap();

    // 1. Sembrar catálogo inicial en origen (padre -> hija) y ejecutar bootstrap
    sqlx::query(
        "INSERT INTO fondos (id, codigo, etiqueta, nombre_legal, cna_sufijo, es_default, activo, created_at, updated_at) VALUES \
         (1, 'KPI', 'KP INVEST', 'KP INVEST S.A.C.', 'KPI', 1, 1, '2026-12-16 10:00:00', '2026-12-16 10:00:00'), \
         (2, 'FIP', 'FONDO FIP', 'FONDO DE INVERSION PRIVADO S.A.', 'FIP', 0, 1, '2026-12-16 10:00:00', '2026-12-16 10:00:00')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO cosechas_fondos (id, cosecha, fondo_id, activo, observacion, created_at, updated_at) VALUES \
         (10, 'BBVA1', 1, 1, 'Cosecha inicial KPI', '2026-12-16 10:05:00', '2026-12-16 10:05:00')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let boot = BootstrapEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    let summary = boot.run_bootstrap_v3(100, false).await.unwrap();
    assert_eq!(summary.table_hashes.len(), 18);
    assert_eq!(summary.total_rows, 3);

    let rep_fondos: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.fondos",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    let rep_cf: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.cosechas_fondos",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(rep_fondos, 2);
    assert_eq!(rep_cf, 1);

    // 2. Inserción incremental de nueva cosecha + actualización de fondo en origen
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    sqlx::query(
        "INSERT INTO cosechas_fondos (id, cosecha, fondo_id, activo, observacion, created_at, updated_at) VALUES \
         (11, 'CONFIANZA_12', 2, 1, 'Nueva cosecha FIP', '2026-12-16 11:00:00', '2026-12-16 11:00:00')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE fondos SET etiqueta = 'FONDO FIP V2', nombre_legal = 'FONDO FIP ACTUALIZADO S.A.', updated_at = '2026-12-16 11:05:00' WHERE id = 2",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let inc_1 = engine
        .run_incremental_sync(&[], 100, 60, false, false)
        .await
        .unwrap();
    assert!(inc_1.inserts >= 1);
    assert!(inc_1.updates >= 1);

    let fondo_2_etq: String = sqlx::query(&format!(
        "SELECT etiqueta FROM `{}`.fondos WHERE id = 2",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(fondo_2_etq, "FONDO FIP V2");

    let cf_11_fondo: u64 = sqlx::query(&format!(
        "SELECT fondo_id FROM `{}`.cosechas_fondos WHERE id = 11 AND cosecha = 'CONFIANZA_12'",
        cfg.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(cf_11_fondo, 2);

    // 3. Validar ON DELETE RESTRICT en origen (no se puede eliminar fondo referenciado)
    let restrict_err = sqlx::query("DELETE FROM fondos WHERE id = 2")
        .execute(&pools.source)
        .await;
    assert!(
        restrict_err.is_err(),
        "ON DELETE RESTRICT debe impedir borrar un fondo referenciado por cosechas_fondos"
    );

    // 4. Eliminar hija primero y luego padre en origen -> replicación incremental limpia en orden inverso
    sqlx::query("DELETE FROM cosechas_fondos WHERE id = 11")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("DELETE FROM fondos WHERE id = 2")
        .execute(&pools.source)
        .await
        .unwrap();

    let inc_2 = engine
        .run_incremental_sync(&[], 100, 60, false, false)
        .await
        .unwrap();
    assert_eq!(inc_2.deletes, 2);

    let rec = ReconciliationEngine::new(
        pools.source.clone(),
        pools.target.clone(),
        cfg.target_schema.clone(),
        cfg.control_db.clone(),
        cfg.source_db_name.clone(),
        cfg.periodo_activo,
    );
    let report = rec.reconcile_manifest_v3(100, false, true).await.unwrap();
    assert_eq!(report.len(), 18);
    for st in &report {
        assert!(st.hashes_match, "Deriva inesperada en {}", st.table_name);
    }

    assert!(
        DatabaseService::validate_replica_integrity_16(&pools.target, &cfg.target_schema)
            .await
            .unwrap()
            .is_empty()
    );
}
