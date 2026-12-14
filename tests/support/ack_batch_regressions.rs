use super::*;
use kp_crm_sync::audit::logger::AckResolution;
use kp_crm_sync::cdc::ack_batch::{validate_response, AckBatchItem};
use kp_crm_sync::sync::BatchProcessor;

#[tokio::test]
async fn ack_v2_consumer_execute_permission_does_not_require_delete() {
    let p = setup_pools().await;
    seed_accounts(&p, 1).await;
    let source = sqlx::MySqlPool::connect(
        "mysql://kp_ack_consumer:ack_fixture_only@127.0.0.1:13306/u480021566_kpinvest_bd",
    )
    .await
    .unwrap();
    assert!(sqlx::query("DELETE FROM crm_sync_dirty WHERE 1=0")
        .execute(&source)
        .await
        .is_err());
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let snap = reader.fetch_snapshot_batch(1).await.unwrap();
    let restricted = MariaDbDirtyTableReader::new(source);
    assert_eq!(
        restricted
            .acknowledge_batch(&snap.state.epoch, &snap.records)
            .await
            .unwrap(),
        vec![AckResolution::Confirmed]
    );
    assert_eq!(reader.count_pending().await.unwrap(), 0);
}

#[tokio::test]
async fn ack_v2_waits_for_concurrent_replacement_and_retains_new_revision() {
    let p = setup_pools().await;
    seed_accounts(&p, 1).await;
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let snap = reader.fetch_snapshot_batch(1).await.unwrap();
    let mut writer = p.source.begin().await.unwrap();
    sqlx::query("UPDATE clientes_cuentas SET numdoc='concurrent' WHERE id=?")
        .bind(snap.records[0].fila_id)
        .execute(&mut *writer)
        .await
        .unwrap();
    let epoch = snap.state.epoch.clone();
    let records = snap.records.clone();
    let mut ack = tokio::spawn(async move { reader.acknowledge_batch(&epoch, &records).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut ack)
            .await
            .is_err()
    );
    writer.commit().await.unwrap();
    assert_eq!(ack.await.unwrap().unwrap(), vec![AckResolution::Superseded]);
    let reader = MariaDbDirtyTableReader::new(p.source);
    assert_eq!(reader.count_pending().await.unwrap(), 1);
    let latest = reader.fetch_snapshot_batch(1).await.unwrap();
    assert_ne!(latest.records[0].revision, snap.records[0].revision);
}

#[cfg(feature = "test-fault-injection")]
async fn exercise_batch_fault(point: &str, abrupt: bool) {
    let (c, p) = crate::cdc_regressions::faults::lab().await;
    for table in ["asignar_clientes", "clientes_cuentas", "users"] {
        sqlx::query(&format!("DELETE FROM {}.{table}", c.target_schema))
            .execute(&p.target)
            .await
            .unwrap();
    }
    sqlx::query("DELETE FROM crm_sync_dirty")
        .execute(&p.source)
        .await
        .unwrap();
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let state = reader.get_state().await.unwrap();
    AuditLogger::set_local_epoch(&p.target, &c.control_db, &state.epoch, None, None)
        .await
        .unwrap();
    // Drain prior audit before introducing new test changes.
    SyncEngine::new(p.source.clone(), p.target.clone(), c.clone())
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    seed_accounts(&p, 3).await;
    let snap = reader.fetch_snapshot_batch(10).await.unwrap();
    assert_eq!(snap.records.len(), 3);
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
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
    let before_commit = point == "before_target_commit";
    let after_ack = point == "after_ack_before_local_resolution";
    let n: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM {}.clientes_cuentas",
        c.target_schema
    ))
    .fetch_one(&p.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(n, if before_commit { 0 } else { 3 });
    assert_eq!(
        reader.count_pending().await.unwrap(),
        if after_ack { 0 } else { 3 }
    );
    let original = if before_commit {
        vec![]
    } else {
        audit_image(&p, &c, &snap.records).await
    };
    let run=sqlx::query(&format!("SELECT run_id,estado,finished_at_utc IS NOT NULL AS finished,error_mensaje FROM {}.crm_sync_runs ORDER BY started_at_utc DESC LIMIT 1",c.control_db))
        .fetch_one(&p.target).await.unwrap();
    assert_eq!(
        run.get::<String, _>("estado"),
        if abrupt { "running" } else { "failed" }
    );
    assert_eq!(run.get::<i32, _>("finished"), if abrupt { 0 } else { 1 });
    if !abrupt {
        assert!(run.get::<String, _>("error_mensaje").contains("test fault"));
    }
    let interrupted_run: String = run.get("run_id");
    if abrupt {
        sqlx::query(&format!("UPDATE {}.crm_sync_runs SET started_at_utc=UTC_TIMESTAMP(6)-INTERVAL 31 MINUTE WHERE run_id=?",c.control_db))
            .bind(&interrupted_run).execute(&p.target).await.unwrap();
    }
    let recovered = SyncEngine::new(p.source.clone(), p.target.clone(), c.clone())
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(recovered.inserts, if before_commit { 3 } else { 0 });
    let final_image = audit_image(&p, &c, &snap.records).await;
    if !before_commit {
        assert_eq!(original, final_image);
    }
    for row in &final_image {
        assert_eq!(row.0, "INSERT");
    }
    let applied_run = &final_image[0].1;
    for table in ["crm_sync_cambios", "crm_sync_reportes_pendientes"] {
        let n: i64 = sqlx::query(&format!(
            "SELECT COUNT(*) FROM {}.{table} WHERE run_id=?",
            c.control_db
        ))
        .bind(applied_run)
        .fetch_one(&p.target)
        .await
        .unwrap()
        .get(0);
        assert_eq!(n, 3);
    }
    let n:i64=sqlx::query(&format!("SELECT COUNT(*) FROM {}.crm_sync_cdc_revisions WHERE applied_run_id=? AND confirmed_to_source=1 AND ack_status=?",c.control_db))
        .bind(applied_run).bind(if after_ack {"already_absent"} else {"confirmed"})
        .fetch_one(&p.target).await.unwrap().get(0);
    assert_eq!(n, 3);
    assert_eq!(reader.count_pending().await.unwrap(), 0);
    let closed=sqlx::query(&format!("SELECT estado,finished_at_utc IS NOT NULL,error_mensaje FROM {}.crm_sync_runs WHERE run_id=?",c.control_db))
        .bind(&interrupted_run).fetch_one(&p.target).await.unwrap();
    assert_eq!(closed.get::<String, _>(0), "failed");
    assert_eq!(closed.get::<i32, _>(1), 1);
    assert!(!closed.get::<String, _>(2).is_empty());
}

#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn ack_v2_batch_before_commit_controlled() {
    exercise_batch_fault("before_target_commit", false).await;
}
#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn ack_v2_batch_before_commit_abort() {
    exercise_batch_fault("before_target_commit", true).await;
}
#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn ack_v2_batch_after_commit_controlled() {
    exercise_batch_fault("after_target_commit_before_ack", false).await;
}
#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn ack_v2_batch_after_commit_abort() {
    exercise_batch_fault("after_target_commit_before_ack", true).await;
}
#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn ack_v2_batch_after_ack_controlled() {
    exercise_batch_fault("after_ack_before_local_resolution", false).await;
}
#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn ack_v2_batch_after_ack_abort() {
    exercise_batch_fault("after_ack_before_local_resolution", true).await;
}

async fn seed_accounts(p: &DbPools, n: usize) {
    for _ in 0..n {
        sqlx::query("INSERT INTO clientes_cuentas(numdoc) VALUES ('0001234567890123456789012345')")
            .execute(&p.source)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn opt01_shared_dependencies_are_read_in_bounded_sets() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    let user = sqlx::query(
        "INSERT INTO users(name,email,password,role) VALUES ('dependency',?,'fixture','asesor')",
    )
    .bind(format!("{}@test", Uuid::new_v4()))
    .execute(&p.source)
    .await
    .unwrap()
    .last_insert_id();
    let account = sqlx::query("INSERT INTO clientes_cuentas(numdoc) VALUES ('dependency')")
        .execute(&p.source)
        .await
        .unwrap()
        .last_insert_id();
    SyncEngine::new(p.source.clone(), p.target.clone(), c.clone())
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    let row = format!("('0000123','text',{account},{user},{user},{user})");
    sqlx::query(&format!("INSERT INTO asignar_clientes(numdoc,operacion,cliente_cuenta_id,solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id) VALUES {}",vec![row;201].join(",")))
        .execute(&p.source).await.unwrap();
    let s = SyncEngine::new(p.source.clone(), p.target.clone(), c)
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(s.inserts, 201);
    assert!(
        s.stages["records_dependencies"].queries <= 12,
        "{:?}",
        s.stages
    );
    assert_eq!(s.stages["remote_ack"].queries, 1);
    assert_eq!(s.stages["referential_validation"].queries, 1);
}

#[tokio::test]
async fn ack_v2_exact_identity_superseded_absent_and_retry() {
    let p = setup_pools().await;
    seed_accounts(&p, 3).await;
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let snap = reader.fetch_snapshot_batch(20).await.unwrap();
    let records = &snap.records;
    assert_eq!(records.len(), 3);
    sqlx::query("UPDATE clientes_cuentas SET numdoc='changed' WHERE id=?")
        .bind(records[1].fila_id)
        .execute(&p.source)
        .await
        .unwrap();
    let mut request = records.clone();
    let mut absent = records[0].clone();
    absent.fila_id = u64::MAX; // decimal string protocol, no JavaScript precision loss
    request.push(absent);
    let mut wrong_table = records[0].clone();
    wrong_table.tabla = "users".into();
    request.push(wrong_table);
    let result = reader
        .acknowledge_batch(&snap.state.epoch, &request)
        .await
        .unwrap();
    assert_eq!(
        result,
        vec![
            AckResolution::Confirmed,
            AckResolution::Superseded,
            AckResolution::Confirmed,
            AckResolution::AlreadyAbsent,
            AckResolution::AlreadyAbsent
        ]
    );
    let retry = reader
        .acknowledge_batch(&snap.state.epoch, &request)
        .await
        .unwrap();
    assert_eq!(retry[0], AckResolution::AlreadyAbsent);
    assert_eq!(retry[1], AckResolution::Superseded);
    assert_eq!(reader.count_pending().await.unwrap(), 1);
    let latest = reader.fetch_snapshot_batch(1).await.unwrap();
    assert_ne!(latest.records[0].revision, records[1].revision);
}

#[tokio::test]
async fn ack_v2_epoch_rotation_and_inactive_preserve_all_revisions() {
    let p = setup_pools().await;
    seed_accounts(&p, 3).await;
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let snap = reader.fetch_snapshot_batch(20).await.unwrap();
    // Rotate after the same revisions were observed. No wrong-epoch ACK is valid.
    sqlx::query("UPDATE crm_sync_state SET epoch=UUID() WHERE id=1")
        .execute(&p.source)
        .await
        .unwrap();
    assert_eq!(
        reader
            .acknowledge_batch(&snap.state.epoch, &snap.records)
            .await
            .unwrap(),
        vec![AckResolution::PendingEpochCheck; 3]
    );
    sqlx::query("UPDATE crm_sync_state SET epoch=?,capture_active=0 WHERE id=1")
        .bind(&snap.state.epoch)
        .execute(&p.source)
        .await
        .unwrap();
    assert_eq!(
        reader
            .acknowledge_batch(&snap.state.epoch, &snap.records)
            .await
            .unwrap(),
        vec![AckResolution::PendingEpochCheck; 3]
    );
    assert_eq!(reader.count_pending().await.unwrap(), 3);
    sqlx::query("UPDATE crm_sync_state SET capture_active=1 WHERE id=1")
        .execute(&p.source)
        .await
        .unwrap();
}

#[tokio::test]
async fn ack_v2_malformed_envelope_is_atomic() {
    let p = setup_pools().await;
    seed_accounts(&p, 1).await;
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let snap = reader.fetch_snapshot_batch(1).await.unwrap();
    let r = &snap.records[0];
    let valid =
        serde_json::json!({"tabla":r.tabla,"fila_id":r.fila_id.to_string(),"revision":r.revision});
    for bad in [
        serde_json::json!([]),
        serde_json::json!([valid, valid]),
        serde_json::json!([valid,{"tabla":"users","fila_id":"18446744073709551616","revision":r.revision}]),
        serde_json::json!([valid,{"tabla":"users","fila_id":"1junk","revision":r.revision}]),
        serde_json::json!([valid,{"tabla":"users","fila_id":"1","revision":format!("{}extra",r.revision)}]),
        serde_json::json!(vec![valid.clone(); 501]),
    ] {
        assert!(sqlx::query("CALL crm_sync_ack_batch_v2(?,?)")
            .bind(&snap.state.epoch)
            .bind(bad.to_string())
            .fetch_all(&p.source)
            .await
            .is_err());
        assert_eq!(reader.count_pending().await.unwrap(), 1);
    }
    assert_eq!(
        reader
            .acknowledge_batch(&snap.state.epoch, &snap.records)
            .await
            .unwrap(),
        vec![AckResolution::Confirmed]
    );
}

async fn audit_image(
    p: &DbPools,
    c: &AppConfig,
    records: &[CdcRecord],
) -> Vec<(String, String, String)> {
    let mut image = Vec::new();
    for r in records {
        let row=sqlx::query(&format!("SELECT accion,applied_run_id,CAST(applied_at_utc AS CHAR) FROM {}.crm_sync_cdc_revisions WHERE revision=?",c.control_db))
            .bind(&r.revision).fetch_one(&p.target).await.unwrap();
        image.push((row.get(0), row.get(1), row.get(2)));
    }
    image
}

#[tokio::test]
async fn ack_v2_partial_or_lost_reply_recovers_without_duplicate_effects() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    seed_accounts(&p, 3).await;
    let reader = MariaDbDirtyTableReader::new(p.source.clone());
    let snap = reader.fetch_snapshot_batch(20).await.unwrap();
    let run = Uuid::new_v4();
    BatchProcessor::process_snapshot_batch(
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
    let original = audit_image(&p, &c, &snap.records).await;
    // Real remote COMMIT, followed by deliberate reply loss at the transport boundary.
    let _lost = reader
        .acknowledge_batch(&snap.state.epoch, &snap.records)
        .await
        .unwrap();
    let partial: Vec<_> = snap
        .records
        .iter()
        .take(2)
        .enumerate()
        .map(|(i, r)| AckBatchItem {
            contract_version: 2,
            idx: i + 1,
            epoch: snap.state.epoch.clone(),
            tabla: r.tabla.clone(),
            fila_id: r.fila_id.to_string(),
            revision: r.revision.clone(),
            status: "confirmed".into(),
            current_revision: Some(r.revision.clone()),
        })
        .collect();
    assert!(validate_response(&snap.state.epoch, &snap.records, &partial).is_err());
    assert!(validate_response(&snap.state.epoch, &snap.records, &[]).is_err());
    let pending: i64=sqlx::query(&format!("SELECT COUNT(*) FROM {}.crm_sync_cdc_revisions WHERE applied_run_id=? AND confirmed_to_source=0",c.control_db))
        .bind(run.to_string()).fetch_one(&p.target).await.unwrap().get(0);
    assert_eq!(pending, 3);
    assert_eq!(reader.count_pending().await.unwrap(), 0);
    let recovery = SyncEngine::new(p.source.clone(), p.target.clone(), c.clone())
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(recovery.inserts + recovery.updates + recovery.deletes, 0);
    assert_eq!(original, audit_image(&p, &c, &snap.records).await);
    for table in ["crm_sync_cambios", "crm_sync_reportes_pendientes"] {
        let n: i64 = sqlx::query(&format!(
            "SELECT COUNT(*) FROM {}.{table} WHERE run_id=?",
            c.control_db
        ))
        .bind(run.to_string())
        .fetch_one(&p.target)
        .await
        .unwrap()
        .get(0);
        assert_eq!(n, 3);
    }
    let resolved:i64=sqlx::query(&format!("SELECT COUNT(*) FROM {}.crm_sync_cdc_revisions WHERE applied_run_id=? AND confirmed_to_source=1 AND ack_status='already_absent'",c.control_db))
        .bind(run.to_string()).fetch_one(&p.target).await.unwrap().get(0);
    assert_eq!(resolved, 3);
}

#[tokio::test]
async fn opt01_stage_counts_bound_remote_ack_and_local_resolution() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    // Drain older unconfirmed audit from independent tests before measuring.
    SyncEngine::new(p.source.clone(), p.target.clone(), c.clone())
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    seed_accounts(&p, 100).await;
    let s = SyncEngine::new(p.source.clone(), p.target.clone(), c)
        .run_incremental_sync(&[], 500, 30, false, false)
        .await
        .unwrap();
    assert_eq!(s.inserts, 100);
    assert_eq!(s.stages["remote_ack"].queries, 1);
    assert_eq!(s.stages["local_ack_resolution"].queries, 1);
    assert_eq!(s.stages["referential_validation"].queries, 1);
    assert_eq!(s.stages["commit"].queries, 1);
    assert!(
        s.stages["records_dependencies"].queries <= 4,
        "{:?}",
        s.stages
    );
    assert_eq!(s.stages["hash_compare"].calls, 100);
    assert_eq!(s.stages["target_write"].queries, 100);
    assert_eq!(s.stages["audit"].queries, 300);
    println!("OPT01 stages={}", serde_json::json!(s.stages));
}

#[tokio::test]
async fn opt01_zero_budget_keeps_unprocessed_revisions() {
    let p = setup_pools().await;
    let c = AppConfig::load().unwrap();
    seed_accounts(&p, 3).await;
    let s = SyncEngine::new(p.source.clone(), p.target.clone(), c)
        .run_incremental_sync(&[], 1, 0, false, false)
        .await
        .unwrap();
    assert_eq!(s.total_leidos, 0);
    assert_eq!(s.stages["remote_ack"].queries, 0);
    assert_eq!(
        MariaDbDirtyTableReader::new(p.source)
            .count_pending()
            .await
            .unwrap(),
        3
    );
}
