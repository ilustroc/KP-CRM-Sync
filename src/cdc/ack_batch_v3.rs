//! Validación estricta del protocolo ACK batch v3 (`crm_sync_ack_batch_v3`).
//! Soporta las 16 tablas, identidades `uint` y `text`, límite JSON de 524,288 bytes
//! y verificación exacta byte-por-byte de cada eco y estado retornado.

use crate::audit::logger::AckResolution;
use crate::cdc::contract::CdcV3Record;
use crate::domain::key::{is_valid_uuid_v4_lower, CdcKey};
use crate::domain::table::CrmTable;
use crate::error::{CdcError, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub const ACK_V3_BATCH_LIMIT: usize = 500;
pub const ACK_V3_MAX_JSON_BYTES: usize = 524_288;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AckBatchV3Item {
    pub contract_version: u32,
    pub idx: usize,
    pub epoch: String,
    pub tabla: String,
    pub tipo_clave: String,
    pub fila_id: String,
    pub revision: String,
    pub status: String,
    pub current_revision: Option<String>,
    pub current_fila_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckV3Outcome {
    pub resolution: AckResolution,
    pub current_revision: Option<String>,
    pub current_fila_id: Option<String>,
}

/// Aproximación determinista de plegado `utf8mb4_unicode_ci` para detectar
/// alias lógicos en el mismo lote ACK (case + acentos latinos comunes).
fn fold_uca_ci(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars().flat_map(|c| c.to_lowercase()) {
        // Ignorar marcas combinantes Unicode (U+0300..=U+036F)
        if ('\u{0300}'..='\u{036f}').contains(&ch) {
            continue;
        }
        let folded = match ch {
            'á' | 'à' | 'â' | 'ä' | 'ã' | 'å' | 'ā' | 'ă' | 'ą' => 'a',
            'é' | 'è' | 'ê' | 'ë' | 'ē' | 'ĕ' | 'ė' | 'ę' | 'ě' => 'e',
            'í' | 'ì' | 'î' | 'ï' | 'ĩ' | 'ī' | 'ĭ' | 'į' | 'ı' => 'i',
            'ó' | 'ò' | 'ô' | 'ö' | 'õ' | 'ø' | 'ō' | 'ŏ' | 'ő' => 'o',
            'ú' | 'ù' | 'û' | 'ü' | 'ũ' | 'ū' | 'ŭ' | 'ů' | 'ű' | 'ų' => 'u',
            'ñ' | 'ń' | 'ņ' | 'ň' => 'n',
            'ç' | 'ć' | 'ĉ' | 'ċ' | 'č' => 'c',
            'ý' | 'ÿ' | 'ŷ' => 'y',
            'ž' | 'ź' | 'ż' => 'z',
            'š' | 'ś' | 'ŝ' | 'ş' => 's',
            'ř' | 'ŕ' | 'ŗ' => 'r',
            'ť' | 'ţ' | 'ŧ' => 't',
            'ď' | 'đ' => 'd',
            'ł' | 'ĺ' | 'ļ' | 'ľ' => 'l',
            other => other,
        };
        out.push(folded);
    }
    out
}

/// Construye el sobre JSON UTF-8 con exactamente 4 campos string por elemento y
/// verifica el límite de 1..500 identidades, unicidad lógica y 524,288 bytes.
pub fn build_ack_v3_payload(records: &[CdcV3Record]) -> Result<String> {
    if records.is_empty() || records.len() > ACK_V3_BATCH_LIMIT {
        return Err(CdcError::AckFailed("ACK v3 requires 1..500 records".into()).into());
    }

    let mut seen_keys: HashSet<(&str, &str, String)> = HashSet::with_capacity(records.len());
    let mut items = Vec::with_capacity(records.len());

    for r in records {
        let table = CrmTable::from_name(&r.tabla).ok_or_else(|| {
            CdcError::AckFailed(format!("Tabla no autorizada para ACK v3: '{}'", r.tabla))
        })?;
        r.key.validate_for_table(table)?;
        if !is_valid_uuid_v4_lower(&r.revision) {
            return Err(CdcError::AckFailed(format!(
                "Revisión UUID inválida para ACK v3: '{}'",
                r.revision
            ))
            .into());
        }
        let logical_key = match r.key.kind {
            crate::domain::key::CdcKeyKind::Uint => r.key.value.clone(),
            crate::domain::key::CdcKeyKind::Text => fold_uca_ci(&r.key.value),
        };
        if !seen_keys.insert((&r.tabla, r.key.kind.as_str(), logical_key)) {
            return Err(CdcError::AckFailed(format!(
                "Clave duplicada en lote ACK v3: {}.{}",
                r.tabla, r.key
            ))
            .into());
        }

        items.push(serde_json::json!({
            "tabla": r.tabla,
            "tipo_clave": r.key.kind.as_str(),
            "fila_id": r.key.value,
            "revision": r.revision,
        }));
    }

    let payload = serde_json::Value::Array(items).to_string();
    if payload.len() > ACK_V3_MAX_JSON_BYTES {
        return Err(CdcError::AckFailed(format!(
            "Payload ACK v3 excede 524,288 bytes ({} bytes)",
            payload.len()
        ))
        .into());
    }
    Ok(payload)
}

/// Valida estrictamente la respuesta completa de `crm_sync_ack_batch_v3` sin permitir
/// respuestas parciales, duplicadas, alteración de bytes en `fila_id` ni estados inconsistentes.
pub fn validate_v3_response(
    epoch: &str,
    records: &[CdcV3Record],
    items: &[AckBatchV3Item],
) -> Result<Vec<AckV3Outcome>> {
    let invalid = || CdcError::AckFailed("Incomplete or invalid ACK batch v3 response".into());
    if records.is_empty() || records.len() > ACK_V3_BATCH_LIMIT || items.len() != records.len() {
        return Err(invalid().into());
    }

    let mut outcomes: Vec<Option<AckV3Outcome>> = vec![None; records.len()];
    for item in items {
        let i = item.idx.checked_sub(1).ok_or_else(invalid)?;
        let record = records.get(i).ok_or_else(invalid)?;
        if outcomes[i].is_some()
            || item.contract_version != 3
            || item.epoch != epoch
            || item.tabla != record.tabla
            || item.tipo_clave != record.key.kind.as_str()
            || item.fila_id != record.key.value
            || item.revision != record.revision
        {
            return Err(invalid().into());
        }

        let resolution = match item.status.as_str() {
            "confirmed"
                if item.current_revision.as_deref() == Some(&record.revision)
                    && item.current_fila_id.as_deref() == Some(&record.key.value) =>
            {
                AckResolution::Confirmed
            }
            "already_absent"
                if item.current_revision.is_none() && item.current_fila_id.is_none() =>
            {
                AckResolution::AlreadyAbsent
            }
            "superseded"
                if item
                    .current_revision
                    .as_deref()
                    .is_some_and(is_valid_uuid_v4_lower)
                    && item.current_fila_id.as_deref().is_some_and(|cf| {
                        let table = CrmTable::from_name(&record.tabla);
                        table.is_some_and(|t| {
                            CdcKey::parse_and_validate(t, &item.tipo_clave, cf).is_ok()
                        }) && (item.current_revision.as_deref() != Some(&record.revision)
                            || cf != record.key.value)
                    }) =>
            {
                AckResolution::Superseded
            }
            "pending_epoch_check"
                if item.current_revision.is_none() && item.current_fila_id.is_none() =>
            {
                AckResolution::PendingEpochCheck
            }
            _ => return Err(invalid().into()),
        };

        outcomes[i] = Some(AckV3Outcome {
            resolution,
            current_revision: item.current_revision.clone(),
            current_fila_id: item.current_fila_id.clone(),
        });
    }

    outcomes
        .into_iter()
        .map(|o| o.ok_or_else(|| invalid().into()))
        .collect()
}
