use crate::domain::row::DatabaseRow;
use sha2::{Digest, Sha256};

pub struct RowHasher;

impl RowHasher {
    /// Calcula un hash SHA-256 canónico y determinista sobre las columnas ordenadas.
    /// Garantiza que valores NULL, textos vacíos y ceros iniciales no colisionen.
    pub fn compute_hash(row: &DatabaseRow, columns: &[&str]) -> String {
        let mut hasher = Sha256::new();

        for col in columns {
            hasher.update(col.as_bytes());
            hasher.update(b":");
            if let Some(val) = row.get(col) {
                hasher.update(val.to_canonical_string().as_bytes());
            } else {
                hasher.update(b"__MISSING__");
            }
            hasher.update(b"|");
        }

        hex::encode(hasher.finalize())
    }

    /// Alias para compute_hash
    pub fn calculate_hash(row: &DatabaseRow, columns: &[&str]) -> String {
        Self::compute_hash(row, columns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::row::RowValue;
    use rust_decimal::Decimal;
    use std::str::FromStr;

    #[test]
    fn test_hash_leading_zeros_preserved() {
        let mut row1 = DatabaseRow::new();
        row1.insert("numdoc".into(), RowValue::Text("00123456".into()));

        let mut row2 = DatabaseRow::new();
        row2.insert("numdoc".into(), RowValue::Text("123456".into()));

        let cols = ["numdoc"];
        let hash1 = RowHasher::compute_hash(&row1, &cols);
        let hash2 = RowHasher::compute_hash(&row2, &cols);

        assert_ne!(
            hash1, hash2,
            "00123456 y 123456 deben producir hashes distintos"
        );
    }

    #[test]
    fn test_hash_null_vs_empty_string() {
        let mut row_null = DatabaseRow::new();
        row_null.insert("nota".into(), RowValue::Null);

        let mut row_empty = DatabaseRow::new();
        row_empty.insert("nota".into(), RowValue::Text("".into()));

        let cols = ["nota"];
        let hash_null = RowHasher::compute_hash(&row_null, &cols);
        let hash_empty = RowHasher::compute_hash(&row_empty, &cols);

        assert_ne!(
            hash_null, hash_empty,
            "NULL y '' no deben producir el mismo hash"
        );
    }

    #[test]
    fn test_decimal_normalization() {
        let mut row1 = DatabaseRow::new();
        row1.insert(
            "monto".into(),
            RowValue::Decimal(Decimal::from_str("150.50").unwrap()),
        );

        let mut row2 = DatabaseRow::new();
        row2.insert(
            "monto".into(),
            RowValue::Decimal(Decimal::from_str("150.5").unwrap()),
        );

        let cols = ["monto"];
        let hash1 = RowHasher::compute_hash(&row1, &cols);
        let hash2 = RowHasher::compute_hash(&row2, &cols);

        assert_eq!(
            hash1, hash2,
            "150.50 y 150.5 normalizados deben producir el mismo hash"
        );
    }
}
