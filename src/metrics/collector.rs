use std::time::{Duration, Instant};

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
