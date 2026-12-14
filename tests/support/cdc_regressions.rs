use super::*;
use kp_crm_sync::sync::BatchProcessor;

#[tokio::test]
async fn perf01_full_validation_100k_assignments() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    // Server-side generation, constant Rust memory. 100k indexed, non-null
    // references exercise the joins, rather than measuring an empty baseline.
    sqlx::query("INSERT INTO kp_crm_replica_v3_test.users (id,name,role,active) VALUES (999999,'perf','asesor',1)").execute(&p.target).await.unwrap();
    let digits="(SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)";
    let insert=format!("INSERT INTO kp_crm_replica_v3_test.asignar_clientes (id,numdoc,operacion,solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id) SELECT 10000000+a.n+10*b.n+100*c.n+1000*d.n+10000*e.n,'perf','perf',999999,999999,999999 FROM {digits} a CROSS JOIN {digits} b CROSS JOIN {digits} c CROSS JOIN {digits} d CROSS JOIN {digits} e");
    sqlx::query(&insert).execute(&p.target).await.unwrap();
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    sqlx::query(
        "INSERT INTO crm_sync_dirty VALUES ('clientes_cuentas',99999999,UUID(),UTC_TIMESTAMP(6))",
    )
    .execute(&p.source)
    .await
    .unwrap();
    let snap = reader.fetch_snapshot_batch(1).await.unwrap();
    for sample in 0..5 {
        let start = std::time::Instant::now();
        BatchProcessor::process_snapshot_batch(
            &p.target,
            &c.target_schema,
            &c.control_db,
            &c.source_db_name,
            &snap,
            Uuid::new_v4(),
            202611,
            false,
        )
        .await
        .unwrap();
        println!(
            "PERF01 rows=100000 sample={sample} full_validation_commit_ms={}",
            start.elapsed().as_millis()
        );
    }
}

async fn apply(
    p: &DbPools,
    c: &AppConfig,
    run: Uuid,
    limit: usize,
) -> kp_crm_sync::sync::BatchResult {
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let snapshot = reader.fetch_snapshot_batch(limit).await.unwrap();
    let result = BatchProcessor::process_snapshot_batch(
        &p.target,
        &c.target_schema,
        &c.control_db,
        &c.source_db_name,
        &snapshot,
        run,
        202611,
        false,
    )
    .await
    .unwrap();
    // Independent connection observes every committed batch before any ACK.
    assert!(
        DatabaseService::validate_shadow_replica_integrity(&p.target, &c.target_schema)
            .await
            .unwrap()
            .is_empty()
    );
    for r in &result.confirmed_revisions {
        reader
            .acknowledge_revision(&snapshot.state.epoch, &r.tabla, r.fila_id, &r.revision)
            .await
            .unwrap();
    }
    result
}

#[tokio::test]
async fn int01_child_revision_precedes_parent_batch_one_observer() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    let id = sqlx::query("INSERT INTO asignar_clientes (numdoc,operacion,cliente_cuenta_id) VALUES ('INT01','INT01',NULL)")
        .execute(&p.source).await.unwrap().last_insert_id();
    apply(&p, &c, Uuid::new_v4(), 1).await;
    let account = sqlx::query("INSERT INTO clientes_cuentas (numdoc) VALUES ('INT01')")
        .execute(&p.source)
        .await
        .unwrap()
        .last_insert_id();
    sqlx::query("UPDATE asignar_clientes SET cliente_cuenta_id=? WHERE id=?")
        .bind(account)
        .bind(id)
        .execute(&p.source)
        .await
        .unwrap();
    sqlx::query("UPDATE crm_sync_dirty SET fecha_utc='2000-01-01' WHERE tabla='asignar_clientes' AND fila_id=?").bind(id).execute(&p.source).await.unwrap();
    let result = apply(&p, &c, Uuid::new_v4(), 1).await;
    assert_eq!(result.inserts, 1);
    assert_eq!(result.updates, 1);
    let row = sqlx::query(
        "SELECT cliente_cuenta_id FROM kp_crm_replica_v3_test.asignar_clientes WHERE id=?",
    )
    .bind(id)
    .fetch_one(&p.target)
    .await
    .unwrap();
    assert_eq!(row.get::<u64, _>(0), account);
}

#[tokio::test]
async fn int07_int08_conditional_roles_first_before_last_after() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    let mut users = Vec::new();
    for _ in 0..3 {
        users.push(
            sqlx::query("INSERT INTO users (name,email,password) VALUES ('role',?, 'x')")
                .bind(format!("{}@test", Uuid::new_v4()))
                .execute(&p.source)
                .await
                .unwrap()
                .last_insert_id(),
        );
    }
    let patterns = [
        [Some(users[0]), Some(users[1]), Some(users[2])],
        [Some(users[0]), Some(users[0]), Some(users[2])],
        [Some(users[0]), Some(users[0]), Some(users[0])],
        [None, Some(users[0]), None],
    ];
    let mut ids = Vec::new();
    for roles in patterns {
        ids.push(sqlx::query("INSERT INTO asignar_clientes (numdoc,operacion,solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id,updated_at) VALUES ('roles','roles',?,?,?,'2001-01-01')")
            .bind(roles[0]).bind(roles[1]).bind(roles[2]).execute(&p.source).await.unwrap().last_insert_id());
    }
    apply(&p, &c, Uuid::new_v4(), 100).await;
    let run = Uuid::new_v4();
    for parent in [users[0], users[1]] {
        sqlx::query("DELETE FROM users WHERE id=?")
            .bind(parent)
            .execute(&p.source)
            .await
            .unwrap();
        // Force parent first; leaves the actual child revisions pending.
        sqlx::query(
            "UPDATE crm_sync_dirty SET fecha_utc='1999-01-01' WHERE tabla='users' AND fila_id=?",
        )
        .bind(parent)
        .execute(&p.source)
        .await
        .unwrap();
        apply(&p, &c, run, 1).await;
        for (id, original) in ids.iter().zip(patterns) {
            let row = sqlx::query("SELECT solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id,CAST(updated_at AS CHAR) AS ts FROM kp_crm_replica_v3_test.asignar_clientes WHERE id=?").bind(id).fetch_one(&p.target).await.unwrap();
            for (index, value) in original.iter().enumerate() {
                let expected =
                    value.filter(|v| *v != users[0] && (parent != users[1] || *v != users[1]));
                assert_eq!(row.get::<Option<u64>, _>(index), expected);
            }
            assert_eq!(row.get::<String, _>("ts"), "2001-01-01 00:00:00");
        }
    }
    // A direct update in this same run must retain the first pre-delete state.
    sqlx::query("UPDATE asignar_clientes SET name='direct-after' WHERE id=?")
        .bind(ids[0])
        .execute(&p.source)
        .await
        .unwrap();
    apply(&p, &c, run, 100).await;
    let row = sqlx::query(&format!("SELECT alcance_anterior,alcance_nuevo FROM {}.crm_sync_cambios WHERE run_id=? AND tabla='asignar_clientes' AND fila_id=?",c.control_db))
        .bind(run.to_string()).bind(ids[0].to_string()).fetch_one(&p.target).await.unwrap();
    let before: serde_json::Value = row.get(0);
    let after: serde_json::Value = row.get(1);
    assert_eq!(before["solicitante_user_id"], users[0]);
    assert_eq!(before["asesor_destino_user_id"], users[1]);
    assert_eq!(after["aprobado_por_user_id"], users[2]);
    assert_eq!(after["name"], "direct-after");
    assert!(after.get("solicitante_user_id").unwrap().is_null());
    assert!(after.get("asesor_destino_user_id").unwrap().is_null());
}

#[tokio::test]
async fn bug02_genuine_noop_and_ack_replay_preserve_original_audit() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let rev = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO crm_sync_dirty VALUES ('asignar_clientes',99999999,?,UTC_TIMESTAMP(6))",
    )
    .bind(&rev)
    .execute(&p.source)
    .await
    .unwrap();
    let snap = reader.fetch_snapshot_batch(1).await.unwrap();
    let first = Uuid::new_v4();
    for run in [first, Uuid::new_v4()] {
        let result = BatchProcessor::process_snapshot_batch(
            &p.target,
            &c.target_schema,
            &c.control_db,
            &c.source_db_name,
            &snap,
            run,
            202611,
            false,
        )
        .await
        .unwrap();
        assert_eq!(result.no_ops, 1);
    }
    let row = sqlx::query(&format!(
        "SELECT accion,applied_run_id FROM {}.crm_sync_cdc_revisions WHERE revision=?",
        c.control_db
    ))
    .bind(&rev)
    .fetch_one(&p.target)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>(0), "NO_OP");
    assert_eq!(row.get::<String, _>(1), first.to_string());
    let count: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM {}.crm_sync_reportes_pendientes WHERE run_id=?",
        c.control_db
    ))
    .bind(first.to_string())
    .fetch_one(&p.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(count, 0);
}

#[tokio::test]
async fn negative_integrity_rolls_back_and_retains_dirty() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    let id = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc,operacion) VALUES ('negative','negative')",
    )
    .execute(&p.source)
    .await
    .unwrap()
    .last_insert_id();
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let mut snapshot = reader.fetch_snapshot_batch(1).await.unwrap();
    snapshot
        .source_rows
        .get_mut(&("asignar_clientes".into(), id))
        .unwrap()
        .insert(
            "cliente_cuenta_id".into(),
            kp_crm_sync::domain::row::RowValue::Unsigned(99999999),
        );
    assert!(BatchProcessor::process_snapshot_batch(
        &p.target,
        &c.target_schema,
        &c.control_db,
        &c.source_db_name,
        &snapshot,
        Uuid::new_v4(),
        202611,
        false
    )
    .await
    .is_err());
    assert_eq!(reader.count_pending().await.unwrap(), 1);
    assert!(DatabaseService::fetch_target_row_by_pk(
        &p.target,
        &c.target_schema,
        CrmTable::AsignarClientes,
        id
    )
    .await
    .unwrap()
    .is_none());
}

#[tokio::test]
async fn bug01_controlled_error_closes_run_and_releases_lock() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    sqlx::query("UPDATE crm_sync_state SET capture_active=0 WHERE id=1")
        .execute(&p.source)
        .await
        .unwrap();
    let engine = SyncEngine::new(p.source.clone(), p.target.clone(), c.clone());
    assert!(engine
        .run_incremental_sync(&[], 1, 30, false, false)
        .await
        .is_err());
    let row=sqlx::query(&format!("SELECT estado,error_mensaje,finished_at_utc IS NOT NULL AS finished FROM {}.crm_sync_runs ORDER BY started_at_utc DESC LIMIT 1",c.control_db)).fetch_one(&p.target).await.unwrap();
    assert_eq!(row.get::<String, _>(0), "failed");
    assert!(!row.get::<String, _>(1).is_empty());
    assert_eq!(row.get::<i32, _>(2), 1);
    sqlx::query("UPDATE crm_sync_state SET capture_active=1 WHERE id=1")
        .execute(&p.source)
        .await
        .unwrap();
    engine
        .run_incremental_sync(&[], 1, 0, false, false)
        .await
        .unwrap();
}

#[cfg(feature = "test-fault-injection")]
pub(crate) mod faults {
    use super::*;
    pub(crate) async fn lab() -> (AppConfig, DbPools) {
        let mut c = AppConfig::load().unwrap();
        c.environment = "integration_test".into();
        c.source_url = "mysql://kp_lab:lab_fixture_only@127.0.0.1:13306/u480021566_prueba".into();
        c.source_db_name = "u480021566_prueba".into();
        c.target_url =
            "mysql://kp_sync_pilot:pilot_secret_pass@127.0.0.1:23306/kp_crm_replica_v3_test".into();
        c.execute_reports = false;
        let p = DbPools::init(&c).await.unwrap();
        (c, p)
    }
    #[tokio::test]
    async fn seg02_rejects_production_schemas_reports_and_broad_grants() {
        let (c, p) = lab().await;
        assert!(
            kp_crm_sync::sync::fault::authorize_lab(&c, &p.source, &p.target)
                .await
                .unwrap()
        );
        for field in 0..4 {
            let mut invalid = c.clone();
            match field {
                0 => invalid.source_db_name = "u480021566_kpinvest_bd".into(),
                1 => invalid.target_schema = "kp_crm_replica".into(),
                2 => invalid.control_db = "kp_control".into(),
                _ => invalid.execute_reports = true,
            }
            assert!(
                kp_crm_sync::sync::fault::authorize_lab(&invalid, &p.source, &p.target)
                    .await
                    .is_err()
            );
        }
        let broad = setup_pools().await;
        assert!(
            kp_crm_sync::sync::fault::authorize_lab(&c, &broad.source, &broad.target)
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn fault_child_process() {
        if std::env::var("KP_LAB_CHILD").is_err() {
            return;
        }
        let (c, p) = lab().await;
        let result = SyncEngine::new(p.source, p.target, c)
            .run_incremental_sync(&[], 500, 30, false, false)
            .await;
        assert!(result.is_err());
    }
    async fn exercise(point: &str, abrupt: bool) {
        let (c, p) = lab().await;
        for table in ["asignar_clientes", "clientes_cuentas", "users"] {
            sqlx::query(&format!("DELETE FROM kp_crm_replica_v3_test.{table}"))
                .execute(&p.target)
                .await
                .unwrap();
        }
        sqlx::query("DELETE FROM crm_sync_dirty")
            .execute(&p.source)
            .await
            .unwrap();
        let state = MariaDbDirtyTableReader::new(p.source.clone())
            .get_state()
            .await
            .unwrap();
        AuditLogger::set_local_epoch(&p.target, &c.control_db, &state.epoch, None, None)
            .await
            .unwrap();
        let id = sqlx::query("INSERT INTO clientes_cuentas (numdoc) VALUES ('REC01')")
            .execute(&p.source)
            .await
            .unwrap()
            .last_insert_id();
        let rev: String = sqlx::query(
            "SELECT CONVERT(revision USING utf8mb4) FROM crm_sync_dirty WHERE tabla='clientes_cuentas' AND fila_id=?",
        )
        .bind(id)
        .fetch_one(&p.source)
        .await
        .unwrap()
        .get(0);
        let exe = std::env::current_exe().unwrap();
        let status = tokio::process::Command::new(exe)
            .args([
                "--exact",
                "cdc_regressions::faults::fault_child_process",
                "--nocapture",
            ])
            .env("KP_LAB_CHILD", "1")
            .env("KP_SYNC_TEST_FAULT_POINT", point)
            .env(
                "KP_SYNC_TEST_FAULT_MODE",
                if abrupt { "abort" } else { "error" },
            )
            .status()
            .await
            .unwrap();
        assert_eq!(status.success(), !abrupt);
        let run_row=sqlx::query(&format!("SELECT run_id,estado,finished_at_utc IS NOT NULL AS finished,error_mensaje FROM {}.crm_sync_runs ORDER BY started_at_utc DESC LIMIT 1",c.control_db)).fetch_one(&p.target).await.unwrap();
        assert_eq!(
            run_row.get::<String, _>("estado"),
            if abrupt { "running" } else { "failed" }
        );
        assert_eq!(
            run_row.get::<i32, _>("finished"),
            if abrupt { 0 } else { 1 }
        );
        if !abrupt {
            assert!(run_row
                .get::<String, _>("error_mensaje")
                .contains("test fault"));
        }
        let failed_run: String = run_row.get("run_id");
        if abrupt {
            sqlx::query(&format!("UPDATE {}.crm_sync_runs SET started_at_utc=UTC_TIMESTAMP(6)-INTERVAL 31 MINUTE WHERE run_id=?",c.control_db)).bind(&failed_run).execute(&p.target).await.unwrap();
        }
        let persisted = point != "before_target_commit";
        assert_eq!(
            DatabaseService::fetch_target_row_by_pk(
                &p.target,
                &c.target_schema,
                CrmTable::ClientesCuentas,
                id
            )
            .await
            .unwrap()
            .is_some(),
            persisted
        );
        let pending = MariaDbDirtyTableReader::new(p.source.clone())
            .count_pending()
            .await
            .unwrap();
        assert_eq!(
            pending,
            if point == "after_ack_before_local_resolution" {
                0
            } else {
                1
            }
        );
        let sql=format!("SELECT accion,applied_run_id,CAST(applied_at_utc AS CHAR) AS ts FROM {}.crm_sync_cdc_revisions WHERE revision=?",c.control_db);
        let original = sqlx::query(&sql)
            .bind(&rev)
            .fetch_optional(&p.target)
            .await
            .unwrap();
        let engine = SyncEngine::new(p.source.clone(), p.target.clone(), c.clone());
        engine
            .run_incremental_sync(&[], 1, 30, false, false)
            .await
            .unwrap();
        let closed: String = sqlx::query(&format!(
            "SELECT estado FROM {}.crm_sync_runs WHERE run_id=?",
            c.control_db
        ))
        .bind(&failed_run)
        .fetch_one(&p.target)
        .await
        .unwrap()
        .get(0);
        assert_eq!(closed, "failed");
        let restored = sqlx::query(&sql)
            .bind(&rev)
            .fetch_one(&p.target)
            .await
            .unwrap();
        assert_eq!(restored.get::<String, _>(0), "INSERT");
        let ack = sqlx::query(&format!(
            "SELECT confirmed_to_source,ack_status FROM {}.crm_sync_cdc_revisions WHERE revision=?",
            c.control_db
        ))
        .bind(&rev)
        .fetch_one(&p.target)
        .await
        .unwrap();
        assert_eq!(ack.get::<i8, _>(0), 1);
        assert_eq!(
            ack.get::<String, _>(1),
            if point == "after_ack_before_local_resolution" {
                "already_absent"
            } else {
                "confirmed"
            }
        );
        if let Some(original) = original {
            for i in 0..3 {
                assert_eq!(original.get::<String, _>(i), restored.get::<String, _>(i));
            }
        }
        let run: String = restored.get(1);
        for table in ["crm_sync_cambios", "crm_sync_reportes_pendientes"] {
            let count: i64 = sqlx::query(&format!(
                "SELECT COUNT(*) FROM {}.{} WHERE run_id=?",
                c.control_db, table
            ))
            .bind(&run)
            .fetch_one(&p.target)
            .await
            .unwrap()
            .get(0);
            assert_eq!(count, 1);
        }
        assert_eq!(
            MariaDbDirtyTableReader::new(p.source)
                .count_pending()
                .await
                .unwrap(),
            0
        );
    }
    #[tokio::test]
    async fn rec01_before_commit_controlled() {
        exercise("before_target_commit", false).await;
    }
    #[tokio::test]
    async fn rec01_after_commit_controlled() {
        exercise("after_target_commit_before_ack", false).await;
    }
    #[tokio::test]
    async fn rec01_after_ack_controlled() {
        exercise("after_ack_before_local_resolution", false).await;
    }
    #[tokio::test]
    async fn rec01_before_commit_abort() {
        exercise("before_target_commit", true).await;
    }
    #[tokio::test]
    async fn rec01_after_commit_abort() {
        exercise("after_target_commit_before_ack", true).await;
    }
    #[tokio::test]
    async fn rec01_after_ack_abort() {
        exercise("after_ack_before_local_resolution", true).await;
    }
}
