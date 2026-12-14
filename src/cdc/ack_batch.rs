//! Strict v2 wire validation. No partial/malformed response can resolve local audit.
use crate::audit::logger::AckResolution;
use crate::cdc::contract::CdcRecord;
use crate::error::{CdcError, Result};
use serde::{Deserialize, Serialize};

pub const ACK_BATCH_LIMIT: usize = 500;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AckBatchItem {
    pub contract_version: u32,
    pub idx: usize,
    pub epoch: String,
    pub tabla: String,
    pub fila_id: String,
    pub revision: String,
    pub status: String,
    pub current_revision: Option<String>,
}

pub fn validate_response(
    epoch: &str,
    records: &[CdcRecord],
    items: &[AckBatchItem],
) -> Result<Vec<AckResolution>> {
    let invalid = || CdcError::AckFailed("Incomplete or invalid ACK batch v2 response".into());
    if items.len() != records.len() {
        return Err(invalid().into());
    }
    let mut resolutions = vec![AckResolution::PendingRetry; records.len()];
    let mut seen = vec![false; records.len()];
    for item in items {
        let i = item.idx.checked_sub(1).ok_or_else(invalid)?;
        let record = records.get(i).ok_or_else(invalid)?;
        if seen[i]
            || item.contract_version != 2
            || item.epoch != epoch
            || item.tabla != record.tabla
            || item.fila_id != record.fila_id.to_string()
            || item.revision != record.revision
        {
            return Err(invalid().into());
        }
        seen[i] = true;
        resolutions[i] = match item.status.as_str() {
            "confirmed" if item.current_revision.as_deref() == Some(&record.revision) => {
                AckResolution::Confirmed
            }
            "already_absent" if item.current_revision.is_none() => AckResolution::AlreadyAbsent,
            "superseded"
                if item
                    .current_revision
                    .as_ref()
                    .is_some_and(|r| r != &record.revision && r.len() == 36) =>
            {
                AckResolution::Superseded
            }
            "pending_epoch_check" if item.current_revision.is_none() => {
                AckResolution::PendingEpochCheck
            }
            _ => return Err(invalid().into()),
        };
    }
    Ok(resolutions)
}
