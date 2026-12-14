use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct StageMetric {
    pub elapsed_us: u64,
    /// Submitted SQL commands/round trips, not statements inside a procedure.
    pub queries: u64,
    pub calls: u64,
}

pub type StageMetrics = BTreeMap<String, StageMetric>;
pub type SharedMetrics = Arc<Mutex<StageMetrics>>;
tokio::task_local! { pub static STAGES: SharedMetrics; }

pub fn new_stage_metrics() -> SharedMetrics {
    Arc::new(Mutex::new(
        [
            "dirty_read",
            "records_dependencies",
            "hash_compare",
            "target_write",
            "audit",
            "referential_validation",
            "commit",
            "remote_ack",
            "local_ack_resolution",
            "source_snapshot",
            "snapshot_scheduled_keys",
            "snapshot_queried_keys",
            "snapshot_confirmed_absences",
            "snapshot_expanded_dependencies",
            "snapshot_retries",
            "control",
        ]
        .into_iter()
        .map(|s| (s.to_string(), StageMetric::default()))
        .collect(),
    ))
}

/// Registra contadores agregados por etapa dentro del contexto `STAGES` activo.
pub fn record_counter(stage: &'static str, calls_delta: u64, queries_delta: u64) {
    if let Ok(metrics) = STAGES.try_with(Arc::clone) {
        if let Ok(mut guard) = metrics.lock() {
            let entry = guard.entry(stage.into()).or_default();
            entry.calls += calls_delta;
            entry.queries += queries_delta;
        }
    }
}

/// Drop records failures too; inactive outside the explicitly scoped CDC run.
pub struct StageTimer {
    start: Instant,
    stage: &'static str,
    queries: u64,
    metrics: Option<SharedMetrics>,
}
impl StageTimer {
    pub fn start(stage: &'static str, queries: u64) -> Self {
        Self {
            start: Instant::now(),
            stage,
            queries,
            metrics: STAGES.try_with(Arc::clone).ok(),
        }
    }
}
impl Drop for StageTimer {
    fn drop(&mut self) {
        if let Some(metrics) = &self.metrics {
            if let Ok(mut metrics) = metrics.lock() {
                let value = metrics.entry(self.stage.into()).or_default();
                value.elapsed_us += self.start.elapsed().as_micros() as u64;
                value.queries += self.queries;
                value.calls += 1;
            }
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, Default)]
pub struct SyncMetrics {
    pub source_read_ms: u128,
    pub target_write_ms: u128,
    pub report_refresh_ms: u128,
    pub total_elapsed_ms: u128,
    pub batch_count: usize,
    pub total_records: usize,
}

#[allow(dead_code)]
pub struct MetricsTimer {
    start: Instant,
}

#[allow(dead_code)]
impl MetricsTimer {
    pub fn start() -> Self {
        Self {
            start: Instant::now(),
        }
    }

    pub fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }

    pub fn elapsed_ms(&self) -> u128 {
        self.start.elapsed().as_millis()
    }
}
