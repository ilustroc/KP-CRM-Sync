//! Test-only deterministic interruption points.  The feature is not enabled by
//! default, therefore a production binary cannot activate these with an env var.

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    BeforeTargetCommit,
    AfterTargetCommitBeforeAck,
    AfterAckBeforeLocalResolution,
}

tokio::task_local! {
    pub static LAB_AUTHORIZED: bool;
}

/// Fail closed before any fault-enabled work. SHOW GRANTS rejects broad
/// privileges and role grants; names alone cannot establish isolation.
pub async fn authorize_lab(
    config: &crate::config::AppConfig,
    source: &sqlx::MySqlPool,
    target: &sqlx::MySqlPool,
) -> crate::error::Result<bool> {
    if !cfg!(feature = "test-fault-injection")
        || (config.environment != "integration_test"
            && std::env::var("KP_SYNC_TEST_FAULT_POINT").is_err())
    {
        return Ok(false);
    }
    let reject = || crate::error::SyncAppError::Internal("Lab isolation rejected".into());
    let allowed_lab_pair = (config.source_db_name == "u480021566_prueba"
        && config.target_schema == "kp_crm_replica_v3_test"
        && config.control_db == "kp_control_v3_test")
        || ((config.source_db_name == "u480021566_prueba"
            || config.source_db_name == "kp_crm_cdc16_testing")
            && (config.target_schema == "kp_crm_replica_v16_test"
                || config.target_schema == "kp_crm_cdc16_replica_testing")
            && (config.control_db == "kp_control_v16_test"
                || config.control_db == "kp_cdc16_control_testing"));
    if config.environment != "integration_test" || !allowed_lab_pair || config.execute_reports {
        return Err(reject());
    }
    use sqlx::Row;
    for (pool, allowed) in [
        (source, vec![config.source_db_name.as_str()]),
        (
            target,
            vec![config.target_schema.as_str(), config.control_db.as_str()],
        ),
    ] {
        let grants = sqlx::query("SHOW GRANTS")
            .fetch_all(pool)
            .await
            .map_err(|_| reject())?;
        for row in grants {
            let grant: String = row.try_get(0).map_err(|_| reject())?;
            if grant.starts_with("GRANT USAGE ON *.* TO ") {
                continue;
            }
            if grant.contains("WITH GRANT OPTION")
                || !allowed
                    .iter()
                    .any(|db| grant.contains(&format!(" ON `{db}`.* TO ")))
            {
                return Err(reject());
            }
        }
    }
    Ok(true)
}

pub fn interrupt_if_requested(point: FaultPoint) -> crate::error::Result<()> {
    #[cfg(feature = "test-fault-injection")]
    {
        // A lab binary still refuses activation unless the process explicitly
        // declares the isolated integration-test environment.  Pilot and
        // production deployments cannot enable a fault point accidentally.
        if !LAB_AUTHORIZED.try_with(|v| *v).unwrap_or(false) {
            return Ok(());
        }
        let wanted = match point {
            FaultPoint::BeforeTargetCommit => "before_target_commit",
            FaultPoint::AfterTargetCommitBeforeAck => "after_target_commit_before_ack",
            FaultPoint::AfterAckBeforeLocalResolution => "after_ack_before_local_resolution",
        };
        if std::env::var("KP_SYNC_TEST_FAULT_POINT").ok().as_deref() == Some(wanted) {
            if std::env::var("KP_SYNC_TEST_FAULT_MODE").ok().as_deref() == Some("abort") {
                std::process::abort();
            }
            return Err(crate::error::SyncAppError::Internal(format!(
                "test fault injected at {wanted}"
            )));
        }
    }
    let _ = point;
    Ok(())
}
