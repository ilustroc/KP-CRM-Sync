use crate::domain::table::CrmTable;
use crate::error::{CdcError, Result};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CdcKeyKind {
    Uint,
    Text,
}

impl CdcKeyKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Uint => "uint",
            Self::Text => "text",
        }
    }

    pub fn from_wire(s: &str) -> Option<Self> {
        match s {
            "uint" => Some(Self::Uint),
            "text" => Some(Self::Text),
            _ => None,
        }
    }
}

impl fmt::Display for CdcKeyKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Representación canónica sin pérdida de identidad CDC (`uint` o `text`).
/// La igualdad y el hash son estrictamente binarios (sensibles a mayúsculas, minúsculas y acentos).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CdcKey {
    pub kind: CdcKeyKind,
    pub value: String,
}

impl Ord for CdcKey {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.kind.cmp(&other.kind) {
            Ordering::Equal => match self.kind {
                CdcKeyKind::Uint => {
                    let a = self.value.parse::<u64>();
                    let b = other.value.parse::<u64>();
                    match (a, b) {
                        (Ok(ua), Ok(ub)) => ua.cmp(&ub),
                        _ => self.value.cmp(&other.value),
                    }
                }
                CdcKeyKind::Text => self.value.cmp(&other.value),
            },
            ord => ord,
        }
    }
}

impl PartialOrd for CdcKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl CdcKey {
    pub fn uint(value: u64) -> Self {
        Self {
            kind: CdcKeyKind::Uint,
            value: value.to_string(),
        }
    }

    pub fn text(value: impl Into<String>) -> Self {
        Self {
            kind: CdcKeyKind::Text,
            value: value.into(),
        }
    }

    /// Valida estrictamente tipo y formato canónico respecto a la tabla del manifiesto.
    pub fn parse_and_validate(table: CrmTable, kind_wire: &str, raw_value: &str) -> Result<Self> {
        let kind = CdcKeyKind::from_wire(kind_wire).ok_or_else(|| {
            CdcError::ReadFailed(format!(
                "tipo_clave '{}' inválido para tabla '{}'",
                kind_wire,
                table.table_name()
            ))
        })?;
        let key = Self {
            kind,
            value: raw_value.to_string(),
        };
        key.validate_for_table(table)?;
        Ok(key)
    }

    pub fn validate_for_table(&self, table: CrmTable) -> Result<()> {
        let expected_kind = table.key_kind();
        if self.kind != expected_kind {
            return Err(CdcError::ReadFailed(format!(
                "tipo_clave '{}' no coincide con el contrato '{}' para tabla '{}'",
                self.kind,
                expected_kind,
                table.table_name()
            ))
            .into());
        }

        match self.kind {
            CdcKeyKind::Uint => {
                if !is_canonical_uint_decimal(&self.value) {
                    return Err(CdcError::ReadFailed(format!(
                        "Identidad uint no canónica '{}' para tabla '{}'",
                        self.value,
                        table.table_name()
                    ))
                    .into());
                }
                if table == CrmTable::Migrations {
                    self.value.parse::<u32>().map_err(|_| {
                        CdcError::ReadFailed(format!(
                            "Identidad '{}' excede u32 para tabla 'migrations'",
                            self.value
                        ))
                    })?;
                } else {
                    self.value.parse::<u64>().map_err(|_| {
                        CdcError::ReadFailed(format!(
                            "Identidad '{}' excede u64 para tabla '{}'",
                            self.value,
                            table.table_name()
                        ))
                    })?;
                }
            }
            CdcKeyKind::Text => {
                if table != CrmTable::Notifications {
                    return Err(CdcError::ReadFailed(format!(
                        "tipo_clave 'text' solo autorizado para 'notifications', recibido '{}'",
                        table.table_name()
                    ))
                    .into());
                }
                if self.value.is_empty()
                    || self.value.chars().count() > 36
                    || self.value.len() > 144
                    || self.value.ends_with(' ')
                {
                    return Err(CdcError::ReadFailed(format!(
                        "Identidad text inválida '{}' para notifications",
                        self.value
                    ))
                    .into());
                }
            }
        }
        Ok(())
    }

    pub fn as_u64(&self) -> Option<u64> {
        if self.kind == CdcKeyKind::Uint {
            self.value.parse::<u64>().ok()
        } else {
            None
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.value.as_bytes()
    }

    pub fn as_str(&self) -> &str {
        &self.value
    }
}

impl fmt::Display for CdcKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.kind, self.value)
    }
}

pub fn is_canonical_uint_decimal(s: &str) -> bool {
    if s.is_empty() || s.len() > 20 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if s.len() > 1 && s.starts_with('0') {
        return false;
    }
    true
}

pub fn is_valid_uuid_v4_lower(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, b) in bytes.iter().enumerate() {
        match idx {
            8 | 13 | 18 | 23 => {
                if *b != b'-' {
                    return false;
                }
            }
            _ => {
                if !matches!(b, b'0'..=b'9' | b'a'..=b'f') {
                    return false;
                }
            }
        }
    }
    true
}
