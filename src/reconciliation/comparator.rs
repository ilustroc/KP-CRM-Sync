use crate::domain::hash::RowHasher;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;

#[derive(Debug, Clone)]
pub enum RowDifference {
    Insert(DatabaseRow),
    Update {
        row_id: String,
        source_row: DatabaseRow,
        target_row: DatabaseRow,
    },
    Delete {
        row_id: String,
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
}

pub struct RowComparator;

impl RowComparator {
    /// Compara dos filas correspondientes al mismo ID mediante hash canónico
    pub fn compare_rows(
        table: CrmTable,
        row_id: &str,
        source_row: &DatabaseRow,
        target_row: &DatabaseRow,
    ) -> Option<RowDifference> {
        let cols = table.replicated_columns();
        let source_hash = RowHasher::compute_hash(source_row, cols);
        let target_hash = RowHasher::compute_hash(target_row, cols);

        if source_hash != target_hash {
            Some(RowDifference::Update {
                row_id: row_id.to_string(),
                source_row: source_row.clone(),
                target_row: target_row.clone(),
            })
        } else {
            None
        }
    }
}
