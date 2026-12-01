use crate::domain::key::CdcKeyKind;
use crate::domain::row::{DatabaseRow, RowValue};
use crate::domain::table::CrmTable;
use crate::error::{Result, SyncAppError};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::OnceLock;

pub const RAW_MANIFEST_BYTES: &[u8] = include_bytes!("../../sql/contracts/manifest-v3.json");

pub const EXPECTED_SOURCE_DUMP_SHA256: &str =
    "8dadf3f40746bced8e2d14749a4b10ba3a9f8b704ec8585c004022bc17e9a56d";
pub const EXPECTED_REPLICA_DUMP_SHA256: &str =
    "ea0fe59c3263d7960185c6ae8484a5d2208aa7f33121a09fa0168696ed4004f8";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FkOnDelete {
    SetNull,
    Cascade,
    Restrict,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ManifestKeySpec {
    pub column: String,
    pub kind: CdcKeyKind,
    #[serde(default)]
    pub bits: Option<u8>,
    #[serde(default)]
    pub collation: Option<String>,
    #[serde(default)]
    pub characters: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ColumnDefPair {
    pub source: String,
    pub replica: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableManifest {
    pub key: ManifestKeySpec,
    pub columns: BTreeMap<String, ColumnDefPair>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RelationshipManifest {
    pub name: String,
    pub child: String,
    pub column: String,
    pub parent: String,
    pub parent_column: String,
    pub on_delete: String,
    pub on_update: String,
}

impl RelationshipManifest {
    pub fn on_delete_action(&self) -> FkOnDelete {
        match self.on_delete.to_uppercase().as_str() {
            "SET NULL" => FkOnDelete::SetNull,
            "CASCADE" => FkOnDelete::Cascade,
            _ => FkOnDelete::Restrict,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ColumnParsedSpec {
    pub name: String,
    pub expected_type: String,
    pub expected_collation: Option<String>,
    pub nullable: bool,
    pub decimal_scale: Option<u32>,
    pub is_date: bool,
    pub is_datetime_or_timestamp: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ManifestV3Raw {
    pub version: u32,
    pub source_sha256: String,
    pub replica_sha256: String,
    pub tables: HashMap<String, TableManifest>,
    pub relationships: Vec<RelationshipManifest>,
    pub excluded_columns: HashMap<String, Vec<String>>,
    pub excluded_tables: Vec<String>,
}

/// Vista compilada y validada del manifiesto compartido CDC-16 v3.
pub struct ManifestV3 {
    pub sha256: String,
    pub raw: ManifestV3Raw,
    pub ordered_tables: Vec<CrmTable>,
    pub column_specs: HashMap<CrmTable, Vec<ColumnParsedSpec>>,
    pub outgoing_fks: HashMap<CrmTable, Vec<RelationshipManifest>>,
    pub incoming_fks: HashMap<CrmTable, Vec<RelationshipManifest>>,
}

static MANIFEST_SINGLETON: OnceLock<ManifestV3> = OnceLock::new();

impl ManifestV3 {
    pub fn get() -> &'static Self {
        MANIFEST_SINGLETON.get_or_init(|| {
            Self::parse_from_bytes(RAW_MANIFEST_BYTES)
                .expect("manifest-v3.json embebido debe ser válido e íntegro")
        })
    }

    pub fn parse_from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        let sha256 = hex::encode(hasher.finalize());

        let raw: ManifestV3Raw = serde_json::from_slice(bytes).map_err(|e| {
            SyncAppError::Internal(format!("Error parseando manifest-v3.json: {}", e))
        })?;

        if raw.version != 3 {
            return Err(SyncAppError::Internal(format!(
                "Versión de manifiesto inesperada: {}",
                raw.version
            )));
        }
        if raw.source_sha256 != EXPECTED_SOURCE_DUMP_SHA256
            || raw.replica_sha256 != EXPECTED_REPLICA_DUMP_SHA256
        {
            return Err(SyncAppError::Internal(
                "Hashes de dumps estructurales en manifest-v3.json no coinciden".into(),
            ));
        }

        // Preserve insertion order of tables directly from raw JSON via serde_json::Map
        let doc: serde_json::Value = serde_json::from_slice(bytes).map_err(|e| {
            SyncAppError::Internal(format!("Error leyendo orden de manifest-v3.json: {}", e))
        })?;
        let tables_obj = doc["tables"]
            .as_object()
            .ok_or_else(|| SyncAppError::Internal("manifest-v3.json sin objeto tables".into()))?;

        let mut ordered_tables = Vec::with_capacity(tables_obj.len());
        let mut column_specs = HashMap::new();

        for (table_name, tval) in tables_obj {
            let crm_table = CrmTable::from_name(table_name).ok_or_else(|| {
                SyncAppError::Internal(format!("Tabla desconocida en manifiesto: {}", table_name))
            })?;
            ordered_tables.push(crm_table);

            let cols_obj = tval["columns"].as_object().ok_or_else(|| {
                SyncAppError::Internal(format!("Falta columns en manifiesto para {}", table_name))
            })?;
            let mut specs = Vec::with_capacity(cols_obj.len());
            for (col_name, cval) in cols_obj {
                let replica_def = cval["replica"].as_str().ok_or_else(|| {
                    SyncAppError::Internal(format!(
                        "Falta definición replica para {}.{}",
                        table_name, col_name
                    ))
                })?;
                specs.push(parse_column_spec(col_name, replica_def)?);
            }
            column_specs.insert(crm_table, specs);
        }

        let mut outgoing_fks: HashMap<CrmTable, Vec<RelationshipManifest>> = HashMap::new();
        let mut incoming_fks: HashMap<CrmTable, Vec<RelationshipManifest>> = HashMap::new();
        for rel in &raw.relationships {
            let child = CrmTable::from_name(&rel.child).ok_or_else(|| {
                SyncAppError::Internal(format!("FK child desconocido: {}", rel.child))
            })?;
            let parent = CrmTable::from_name(&rel.parent).ok_or_else(|| {
                SyncAppError::Internal(format!("FK parent desconocido: {}", rel.parent))
            })?;
            outgoing_fks.entry(child).or_default().push(rel.clone());
            incoming_fks.entry(parent).or_default().push(rel.clone());
        }

        // Canonical topological order (parents before children) matching CrmTable::all_in_dependency_order()
        let topo_tables: Vec<CrmTable> = CrmTable::all_in_dependency_order()
            .iter()
            .copied()
            .filter(|t| ordered_tables.contains(t))
            .collect();
        if topo_tables.len() != ordered_tables.len() {
            return Err(SyncAppError::Internal(
                "Desajuste entre tablas del manifiesto y orden topológico".into(),
            ));
        }

        Ok(Self {
            sha256,
            raw,
            ordered_tables: topo_tables,
            column_specs,
            outgoing_fks,
            incoming_fks,
        })
    }

    pub fn columns_for(&self, table: CrmTable) -> &[ColumnParsedSpec] {
        self.column_specs
            .get(&table)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn outgoing(&self, table: CrmTable) -> &[RelationshipManifest] {
        self.outgoing_fks
            .get(&table)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn incoming(&self, table: CrmTable) -> &[RelationshipManifest] {
        self.incoming_fks
            .get(&table)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

fn parse_column_spec(name: &str, replica_def: &str) -> Result<ColumnParsedSpec> {
    let trimmed = replica_def.trim();
    let lower = trimmed.to_ascii_lowercase();

    // Extract base SQL type (e.g. enum(...), decimal(18,2), bigint unsigned, int unsigned, timestamp, longtext)
    let base_type = if lower.starts_with("enum(") {
        let end = trimmed.find(')').ok_or_else(|| {
            SyncAppError::Internal(format!("ENUM malformado para {}: {}", name, replica_def))
        })?;
        trimmed[..=end].to_string()
    } else {
        let mut parts = trimmed.split_whitespace();
        let first = parts.next().unwrap_or_default();
        let second = parts.next().unwrap_or_default();
        if second.eq_ignore_ascii_case("unsigned") {
            format!("{} unsigned", first.to_ascii_lowercase())
        } else {
            first.to_ascii_lowercase()
        }
    };

    // Normalize int display widths like tinyint(1) vs bigint unsigned
    let expected_type = normalize_mysql_type(&base_type);

    let expected_collation = if let Some(idx) = lower.find("collate ") {
        let after = trimmed[idx + 8..].trim();
        after.split_whitespace().next().map(ToString::to_string)
    } else if expected_type.starts_with("varchar")
        || expected_type.starts_with("char")
        || expected_type.starts_with("enum")
        || expected_type.ends_with("text")
    {
        Some("utf8mb4_unicode_ci".to_string())
    } else {
        None
    };

    let nullable = !lower.contains("not null");

    let decimal_scale = if lower.starts_with("decimal(") {
        let open = lower.find('(').unwrap();
        let close = lower[open..].find(')').unwrap() + open;
        let inner = &lower[open + 1..close];
        inner
            .split(',')
            .nth(1)
            .and_then(|s| s.trim().parse::<u32>().ok())
    } else {
        None
    };

    let is_date = expected_type == "date";
    let is_datetime_or_timestamp = expected_type == "datetime" || expected_type == "timestamp";

    Ok(ColumnParsedSpec {
        name: name.to_string(),
        expected_type,
        expected_collation,
        nullable,
        decimal_scale,
        is_date,
        is_datetime_or_timestamp,
    })
}

pub fn normalize_mysql_type(raw_type: &str) -> String {
    let lower = raw_type.trim().to_ascii_lowercase();
    for prefix in ["bigint(", "int(", "smallint("] {
        if let Some(rest) = lower.strip_prefix(prefix) {
            if let Some(close) = rest.find(')') {
                let base = prefix.trim_end_matches('(');
                let suffix = &rest[close + 1..];
                return format!("{}{}", base, suffix);
            }
        }
    }
    lower
}

/// Codifica una fila según la especificación determinista de `docs/cdc16-transport-v3.md`:
/// Para cada columna en orden del manifiesto:
/// - NULL -> 0x00
/// - Valor -> 0x01 || longitud big-endian u64 (8 bytes) || bytes canónicos UTF-8
///
/// Valores no representables (p.ej. Float en lugar de Decimal exacto) devuelven error.
pub fn compute_spec_row_digest(table: CrmTable, row: &DatabaseRow) -> Result<[u8; 32]> {
    let manifest = ManifestV3::get();
    let specs = manifest.columns_for(table);
    let mut hasher = Sha256::new();

    for spec in specs {
        let val = row.get(&spec.name).ok_or_else(|| {
            SyncAppError::Internal(format!(
                "Columna '{}.{}' ausente durante cálculo de digest determinista",
                table.table_name(),
                spec.name
            ))
        })?;
        match encode_spec_value(val, spec)? {
            None => {
                hasher.update([0x00]);
            }
            Some(bytes) => {
                hasher.update([0x01]);
                hasher.update((bytes.len() as u64).to_be_bytes());
                hasher.update(&bytes);
            }
        }
    }

    Ok(hasher.finalize().into())
}

fn encode_spec_value(val: &RowValue, spec: &ColumnParsedSpec) -> Result<Option<Vec<u8>>> {
    match val {
        RowValue::Null => {
            if !spec.nullable {
                return Err(SyncAppError::Internal(format!(
                    "NULL inesperado en columna NOT NULL '{}'",
                    spec.name
                )));
            }
            Ok(None)
        }
        RowValue::Boolean(b) => Ok(Some(if *b { b"1".to_vec() } else { b"0".to_vec() })),
        RowValue::Integer(i) => Ok(Some(i.to_string().into_bytes())),
        RowValue::Unsigned(u) => Ok(Some(u.to_string().into_bytes())),
        RowValue::Decimal(d) => {
            if let Some(scale) = spec.decimal_scale {
                let mut fixed = *d;
                if fixed.scale() > scale {
                    return Err(SyncAppError::Internal(format!(
                        "DECIMAL '{}' excede escala {} en '{}'",
                        d, scale, spec.name
                    )));
                }
                fixed.rescale(scale);
                Ok(Some(fixed.to_string().into_bytes()))
            } else {
                Ok(Some(d.to_string().into_bytes()))
            }
        }
        RowValue::Date(d) => Ok(Some(d.format("%Y-%m-%d").to_string().into_bytes())),
        RowValue::DateTime(dt) => {
            if dt.timestamp_subsec_micros() == 0 {
                Ok(Some(
                    dt.format("%Y-%m-%d %H:%M:%S").to_string().into_bytes(),
                ))
            } else {
                Ok(Some(
                    dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string().into_bytes(),
                ))
            }
        }
        RowValue::Text(s) => Ok(Some(s.as_bytes().to_vec())),
        RowValue::Float(f) => Err(SyncAppError::Internal(format!(
            "Tipo Float no representable ({}) en columna '{}' para digest determinista",
            f, spec.name
        ))),
        RowValue::Json(j) => Ok(Some(j.to_string().into_bytes())),
    }
}

/// Acumulador incremental de digest de tabla: SHA-256 de digests binarios de fila concatenados en orden de PK.
#[derive(Default)]
pub struct TableDigestAccumulator {
    hasher: Sha256,
    row_count: usize,
}

impl TableDigestAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_row_digest(&mut self, digest: &[u8; 32]) {
        self.hasher.update(digest);
        self.row_count += 1;
    }

    pub fn finish_hex(self) -> (usize, String) {
        (self.row_count, hex::encode(self.hasher.finalize()))
    }
}
