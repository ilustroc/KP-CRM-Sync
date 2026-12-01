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
    sqlx::query("ALTER TABLE kp_crm_cdc16_drift_tmp.users ADD COLUMN email VARCHAR(255) NULL")
        .execute(&root_target)
        .await
        .unwrap();
    let drift_res =
        DatabaseService::verify_replica_v3_schema(&root_target, "kp_crm_cdc16_drift_tmp").await;
    assert!(
        drift_res.is_err(),
        "Deriva con columna excluida 'users.email' debe fallar de forma cerrada"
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
    sqlx::query("UPDATE users SET email='x@y.z', password='secret2', remember_token='tok', email_verified_at=UTC_TIMESTAMP(), updated_at=updated_at WHERE id=101")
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
    assert_eq!(s_cas.deletes, 1);
    assert_eq!(s_cas.no_ops, 2); // promesa_cuotas y promesa_operaciones ya eliminadas en cascada -> NO_OP persistido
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
    assert_eq!(applied.table_hashes.len(), 16);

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
    assert_eq!(dry_rec.len(), 16);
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
