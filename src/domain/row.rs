use crate::domain::key::{CdcKey, CdcKeyKind};
use crate::domain::table::CrmTable;
use crate::error::{CdcError, Result};
use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RowValue {
    Null,
    Boolean(bool),
    Integer(i64),
    Unsigned(u64),
    Decimal(Decimal),
    Float(f64),
    Text(String),
    Date(NaiveDate),
    DateTime(DateTime<Utc>),
    Json(serde_json::Value),
}

impl RowValue {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Representación canónica determinista para cálculo de SHA-256
    pub fn to_canonical_string(&self) -> String {
        match self {
            Self::Null => "__NULL__".to_string(),
            Self::Boolean(b) => if *b { "1" } else { "0" }.to_string(),
            Self::Integer(i) => i.to_string(),
            Self::Unsigned(u) => u.to_string(),
            // rust_decimal mantiene la escala normalizada para evitar 15.0 != 15.00
            Self::Decimal(d) => d.normalize().to_string(),
            Self::Float(f) => format!("{:.6}", f),
            Self::Text(s) => s.clone(),
            Self::Date(d) => d.format("%Y-%m-%d").to_string(),
            Self::DateTime(dt) => dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
            Self::Json(j) => j.to_string(),
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Unsigned(u) => Some(*u),
            Self::Integer(i) if *i >= 0 => Some(*i as u64),
            Self::Text(s) => s.parse::<u64>().ok(),
            _ => None,
        }
    }
}

impl fmt::Display for RowValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_canonical_string())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct DatabaseRow {
    pub values: BTreeMap<String, RowValue>,
}

impl DatabaseRow {
    pub fn new() -> Self {
        Self {
            values: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, column: String, value: RowValue) {
        self.values.insert(column, value);
    }

    pub fn get(&self, column: &str) -> Option<&RowValue> {
        self.values.get(column)
    }

    pub fn get_string(&self, column: &str) -> Option<String> {
        self.values.get(column).and_then(|v| match v {
            RowValue::Text(s) => Some(s.clone()),
            RowValue::Null => None,
            other => Some(other.to_canonical_string()),
        })
    }

    pub fn get_primary_key_string(&self, pk_col: &str) -> Option<String> {
        self.values.get(pk_col).map(|v| match v {
            RowValue::Text(s) => s.clone(),
            RowValue::Unsigned(u) => u.to_string(),
            RowValue::Integer(i) => i.to_string(),
            other => other.to_canonical_string(),
        })
    }

    pub fn get_cdc_key(&self, table: CrmTable) -> Result<CdcKey> {
        let pk_val = self.get(table.primary_key()).ok_or_else(|| {
            CdcError::ReadFailed(format!(
                "Columna PK '{}' ausente en fila '{}'",
                table.primary_key(),
                table.table_name()
            ))
        })?;
        let key = match table.key_kind() {
            CdcKeyKind::Uint => {
                let id = pk_val.as_u64().ok_or_else(|| {
                    CdcError::ReadFailed(format!(
                        "PK uint inválida {:?} en tabla '{}'",
                        pk_val,
                        table.table_name()
                    ))
                })?;
                CdcKey::uint(id)
            }
            CdcKeyKind::Text => {
                let s = pk_val.as_str().ok_or_else(|| {
                    CdcError::ReadFailed(format!(
                        "PK text inválida {:?} en tabla '{}'",
                        pk_val,
                        table.table_name()
                    ))
                })?;
                CdcKey::text(s)
            }
        };
        key.validate_for_table(table)?;
        Ok(key)
    }

    /// Extrae el alcance operativo completo para auditoría y reportes preservando
    /// todas las columnas autorizadas presentes (excluyendo siempre credenciales y `data`).
    pub fn extract_scope(&self) -> serde_json::Value {
        const EXCLUDED_SECRET_KEYS: [&str; 4] =
            ["email_verified_at", "password", "remember_token", "data"];
        let mut scope = serde_json::Map::new();
        for (key, val) in &self.values {
            if EXCLUDED_SECRET_KEYS.contains(&key.as_str()) {
                continue;
            }
            scope.insert(key.clone(), serde_json::to_value(val).unwrap_or_default());
        }
        serde_json::Value::Object(scope)
    }

    /// Enmascara un correo electrónico para uso seguro en logs o diagnósticos sin exponer el valor completo.
    pub fn mask_email(email: &str) -> String {
        let trimmed = email.trim();
        if let Some((local, domain)) = trimmed.split_once('@') {
            let prefix: String = local.chars().take(1).collect();
            format!("{}***@{}", prefix, domain)
        } else {
            "***".to_string()
        }
    }

    /// Extrae el alcance exacto con el 100% de las columnas autorizadas de `table`.
    pub fn extract_authorized_scope(
        &self,
        table: crate::domain::table::CrmTable,
    ) -> serde_json::Value {
        let mut scope = serde_json::Map::new();
        for &col in table.replicated_columns() {
            let v = match self.values.get(col) {
                Some(val) => serde_json::to_value(val).unwrap_or(serde_json::Value::Null),
                None => serde_json::Value::Null,
            };
            scope.insert(col.to_string(), v);
        }
        serde_json::Value::Object(scope)
    }
}
