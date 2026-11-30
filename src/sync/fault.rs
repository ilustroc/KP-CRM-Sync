//! Test-only deterministic interruption points.  The feature is not enabled by
//! default, therefore a production binary cannot activate these with an env var.

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    BeforeTargetCommit,
    AfterTargetCommitBeforeAck,
    AfterAckBeforeLocalResolution,
}

pub fn interrupt_if_requested(point: FaultPoint) -> crate::error::Result<()> {
    #[cfg(feature = "test-fault-injection")]
    {
        // A lab binary still refuses activation unless the process explicitly
        // declares the isolated integration-test environment.  Pilot and
        // production deployments cannot enable a fault point accidentally.
        if std::env::var("KP_SYNC_ENVIRONMENT").ok().as_deref() != Some("integration_test") {
            return Ok(());
        }
        let wanted = match point {
            FaultPoint::BeforeTargetCommit => "before_target_commit",
            FaultPoint::AfterTargetCommitBeforeAck => "after_target_commit_before_ack",
            FaultPoint::AfterAckBeforeLocalResolution => "after_ack_before_local_resolution",
        };
        if std::env::var("KP_SYNC_TEST_FAULT_POINT").ok().as_deref() == Some(wanted) {
            return Err(crate::error::SyncAppError::Internal(format!(
                "test fault injected at {wanted}"
            )));
        }
    }
    let _ = point;
    Ok(())
}
