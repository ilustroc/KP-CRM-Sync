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

    /// Extrae el alcance operativo relevante para trazabilidad y reportes (sin secretos ni datos privados).
    pub fn extract_scope(&self) -> serde_json::Value {
        let mut scope = serde_json::Map::new();

        let candidate_keys = [
            "id",
            "created_at",
            "updated_at",
            "origen",
            "fecha_solicitud",
            "fecha_aprobacion",
            "observacion_resolucion",
            "numdoc",
            "operacion",
            "cuenta",
            "nombre",
            "entidad",
            "producto",
            "cosecha",
            "moneda",
            "deuda_capital",
            "deuda_total",
            "cliente_cuenta_id",
            "solicitante_user_id",
            "asesor_destino_user_id",
            "aprobado_por_user_id",
            "ccd_archivo_id",
            "ccd_cliente_id",
            "confirmado_por_user_id",
            "user_id",
            "supervisor_id",
            "promesa_id",
            "lote_id",
            "usuario_id",
            "pre_aprobado_por",
            "aprobado_por",
            "rechazado_por",
            "monto",
            "monto_pagado",
            "fecha",
            "fecha_promesa",
            "fecha_pago",
            "workflow_estado",
            "type",
            "notifiable_type",
            "notifiable_id",
            "read_at",
            "name",
            "role",
            "active",
            "estado",
            "motivo",
            "migration",
            "batch",
            "execution_id",
            "status",
        ];

        for key in &candidate_keys {
            if let Some(val) = self.values.get(*key) {
                scope.insert(
                    (*key).to_string(),
                    serde_json::to_value(val).unwrap_or_default(),
                );
            }
        }

        serde_json::Value::Object(scope)
    }
}
