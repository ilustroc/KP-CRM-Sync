use crate::domain::hash::RowHasher;
use crate::domain::key::CdcKey;
use crate::domain::row::DatabaseRow;

#[derive(Debug, Clone)]
pub enum RowDifference {
    Insert {
        row_id: u64,
        source_row: DatabaseRow,
    },
    Update {
        row_id: u64,
        source_row: DatabaseRow,
        target_row: DatabaseRow,
    },
    Delete {
        row_id: u64,
        target_row: DatabaseRow,
    },
}

#[derive(Debug, Clone)]
pub enum RowDifferenceV3 {
    Insert {
        key: CdcKey,
        source_row: DatabaseRow,
    },
    Update {
        key: CdcKey,
        source_row: DatabaseRow,
        target_row: DatabaseRow,
    },
    Delete {
        key: CdcKey,
        target_row: DatabaseRow,
    },
}

#[derive(Debug, Default, Clone)]
pub struct TableReconciliationStats {
    pub table_name: String,
    pub total_source: usize,
    pub total_target: usize,
    pub matched: usize,
    pub inserts: usize,
    pub updates: usize,
    pub deletes: usize,
    pub duration_ms: u128,
    pub source_digest: String,
    pub target_digest: String,
    pub hashes_match: bool,
}

pub struct RowComparator;

impl RowComparator {
    /// Compara dos filas correspondientes al mismo ID mediante hash canónico
    pub fn compare_rows(
        source_row: &DatabaseRow,
        target_row: &DatabaseRow,
        columns: &[&str],
    ) -> Option<RowDifference> {
        let source_hash = RowHasher::compute_hash(source_row, columns);
        let target_hash = RowHasher::compute_hash(target_row, columns);

        if source_hash != target_hash {
            let row_id = source_row.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
            Some(RowDifference::Update {
                row_id,
                source_row: source_row.clone(),
                target_row: target_row.clone(),
            })
        } else {
            None
        }
    }
}
