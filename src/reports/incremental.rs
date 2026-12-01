use crate::database::DatabaseService;
use crate::error::{DatabaseError, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::{MySqlPool, Row};
use std::collections::{BTreeSet, HashSet};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AffectedClientGroup {
    pub numdoc: String,
    pub entidad: Option<String>,
    pub cosecha: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CambioAuditRecord {
    pub tabla: String,
    pub fila_id: String,
    pub accion: String,
    pub alcance_anterior: Option<Value>,
    pub alcance_nuevo: Option<Value>,
}

#[derive(Debug, Default)]
pub struct ResolvedScopeRefs {
    pub direct_groups: BTreeSet<AffectedClientGroup>,
    pub cuenta_ids: BTreeSet<u64>,
    pub doc_op_pairs: BTreeSet<(String, String)>,
    pub user_ids: BTreeSet<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncrementalReportSummary {
    pub periodo: u32,
    pub mode: String,
    pub execution_id: String,
    pub grupos_evaluados: u64,
    pub cambios_detectados: u64,
    pub excepciones: u64,
    pub registrados: u64,
    pub actualizados: u64,
    pub resultado: String,
    pub excepciones_json: Value,
}

pub struct IncrementalReportResolver;

impl IncrementalReportResolver {
    /// Extrae referencias directas (grupos, cuentas, doc+operacion y usuarios)
    /// a partir de imágenes anteriores y posteriores registradas en `crm_sync_cambios`.
    pub fn collect_scope_references_from_changes(
        changes: &[CambioAuditRecord],
    ) -> ResolvedScopeRefs {
        let mut refs = ResolvedScopeRefs::default();

        for ch in changes {
            match ch.tabla.as_str() {
                "clientes_cuentas" => {
                    for scope_opt in [&ch.alcance_anterior, &ch.alcance_nuevo] {
                        if let Some(Value::Object(obj)) = scope_opt {
                            if let Some(numdoc) = extract_non_empty_str(obj, "numdoc") {
                                let entidad = extract_opt_str(obj, "entidad");
                                let cosecha = extract_opt_str(obj, "cosecha");
                                refs.direct_groups.insert(AffectedClientGroup {
                                    numdoc: numdoc.clone(),
                                    entidad,
                                    cosecha,
                                });
                                if let Some(operacion) = extract_non_empty_str(obj, "operacion") {
                                    refs.doc_op_pairs.insert((numdoc, operacion));
                                }
                            }
                        }
                    }
                }
                "asignar_clientes" => {
                    for scope_opt in [&ch.alcance_anterior, &ch.alcance_nuevo] {
                        if let Some(Value::Object(obj)) = scope_opt {
                            // Incluir cambios aprobados o sin campo estado explícito (compatibilidad histórica)
                            let relevant_estado = extract_opt_str(obj, "estado")
                                .map(|e| e == "aprobada")
                                .unwrap_or(true);
                            if !relevant_estado {
                                continue;
                            }
                            if let Some(cid) = extract_opt_u64(obj, "cliente_cuenta_id") {
                                refs.cuenta_ids.insert(cid);
                            }
                            if let (Some(numdoc), Some(operacion)) = (
                                extract_non_empty_str(obj, "numdoc"),
                                extract_non_empty_str(obj, "operacion"),
                            ) {
                                refs.doc_op_pairs.insert((numdoc, operacion));
                            }
                        }
                    }
                }
                "users" => {
                    if ch.accion == "UPDATE" {
                        let ant_name = ch
                            .alcance_anterior
                            .as_ref()
                            .and_then(|v| v.as_object())
                            .and_then(|m| extract_opt_str(m, "name"));
                        let nue_name = ch
                            .alcance_nuevo
                            .as_ref()
                            .and_then(|v| v.as_object())
                            .and_then(|m| extract_opt_str(m, "name"));
                        if let (Some(a), Some(n)) = (ant_name, nue_name) {
                            if a == n {
                                continue;
                            }
                        }
                    }
                    if let Ok(uid) = ch.fila_id.trim().parse::<u64>() {
                        refs.user_ids.insert(uid);
                    }
                }
                _ => {}
            }
        }

        refs
    }

    /// Resuelve desde `crm_sync_cambios` e índices de réplica todos los grupos
    /// `DOCUMENTO + ENTIDAD + COSECHA` afectados para las corridas indicadas,
    /// sin ejecutar escaneos completos sobre cartera ni CRM.
    pub async fn resolve_affected_groups_for_runs(
        pool: &MySqlPool,
        control_db: &str,
        target_schema: &str,
        run_ids: &[String],
    ) -> Result<Vec<AffectedClientGroup>> {
        if run_ids.is_empty() {
            return Ok(Vec::new());
        }

        let unique_runs: Vec<String> = {
            let mut set = HashSet::new();
            let mut out = Vec::new();
            for r in run_ids {
                if !r.trim().is_empty() && set.insert(r.clone()) {
                    out.push(r.clone());
                }
            }
            out
        };
        if unique_runs.is_empty() {
            return Ok(Vec::new());
        }

        let mut changes = Vec::new();
        for chunk in unique_runs.chunks(100) {
            let ph = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT tabla, fila_id, accion, alcance_anterior, alcance_nuevo \
                 FROM `{}`.`crm_sync_cambios` \
                 WHERE run_id IN ({}) \
                   AND tabla IN ('users', 'clientes_cuentas', 'asignar_clientes') \
                 ORDER BY id ASC",
                control_db, ph
            );
            let mut q = sqlx::query(&sql);
            for rid in chunk {
                q = q.bind(rid);
            }
            let rows = q
                .fetch_all(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{}.crm_sync_cambios", control_db),
                    source: e,
                })?;

            for row in rows {
                let tabla = DatabaseService::decode_str_or_bytes(&row, "tabla");
                let fila_id = DatabaseService::decode_str_or_bytes(&row, "fila_id");
                let accion = DatabaseService::decode_str_or_bytes(&row, "accion");
                let alcance_anterior: Option<Value> = row
                    .try_get::<Option<Value>, _>("alcance_anterior")
                    .ok()
                    .flatten();
                let alcance_nuevo: Option<Value> = row
                    .try_get::<Option<Value>, _>("alcance_nuevo")
                    .ok()
                    .flatten();
                changes.push(CambioAuditRecord {
                    tabla,
                    fila_id,
                    accion,
                    alcance_anterior,
                    alcance_nuevo,
                });
            }
        }

        if changes.is_empty() {
            return Ok(Vec::new());
        }

        let mut refs = Self::collect_scope_references_from_changes(&changes);

        // 1. Expandir usuarios afectados hacia sus asignaciones aprobadas vigentes (índice asesor_destino_user_id)
        if !refs.user_ids.is_empty() {
            let uids: Vec<u64> = refs.user_ids.iter().copied().collect();
            for chunk in uids.chunks(200) {
                let ph = vec!["?"; chunk.len()].join(",");
                let sql = format!(
                    "SELECT cliente_cuenta_id, numdoc, operacion \
                     FROM `{}`.`asignar_clientes` \
                     WHERE asesor_destino_user_id IN ({}) AND estado = 'aprobada'",
                    target_schema, ph
                );
                let mut q = sqlx::query(&sql);
                for uid in chunk {
                    q = q.bind(*uid);
                }
                let rows = q
                    .fetch_all(pool)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{}.asignar_clientes by user", target_schema),
                        source: e,
                    })?;
                for r in rows {
                    if let Ok(Some(cid)) = r.try_get::<Option<u64>, _>("cliente_cuenta_id") {
                        refs.cuenta_ids.insert(cid);
                    }
                    let numdoc = DatabaseService::decode_str_or_bytes(&r, "numdoc");
                    let operacion = DatabaseService::decode_str_or_bytes(&r, "operacion");
                    if !numdoc.is_empty() && !operacion.is_empty() {
                        refs.doc_op_pairs.insert((numdoc, operacion));
                    }
                }
            }
        }

        // 2. Resolver cliente_cuenta_id -> (numdoc, entidad, cosecha) + (numdoc, operacion)
        if !refs.cuenta_ids.is_empty() {
            let cids: Vec<u64> = refs.cuenta_ids.iter().copied().collect();
            for chunk in cids.chunks(200) {
                let ph = vec!["?"; chunk.len()].join(",");
                let sql = format!(
                    "SELECT numdoc, operacion, entidad, cosecha \
                     FROM `{}`.`clientes_cuentas` WHERE id IN ({})",
                    target_schema, ph
                );
                let mut q = sqlx::query(&sql);
                for cid in chunk {
                    q = q.bind(*cid);
                }
                let rows = q
                    .fetch_all(pool)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{}.clientes_cuentas by id", target_schema),
                        source: e,
                    })?;
                for r in rows {
                    let numdoc = decode_opt_str(&r, "numdoc").unwrap_or_default();
                    if numdoc.is_empty() {
                        continue;
                    }
                    let entidad = decode_opt_str(&r, "entidad");
                    let cosecha = decode_opt_str(&r, "cosecha");
                    refs.direct_groups.insert(AffectedClientGroup {
                        numdoc: numdoc.clone(),
                        entidad,
                        cosecha,
                    });
                    if let Some(operacion) = decode_opt_str(&r, "operacion") {
                        if !operacion.is_empty() {
                            refs.doc_op_pairs.insert((numdoc, operacion));
                        }
                    }
                }
            }
        }

        // 3. Resolver (operacion, numdoc) usando índice compuesto wdbi_operacion_numdoc_updated_at
        if !refs.doc_op_pairs.is_empty() {
            let pairs: Vec<(String, String)> = refs.doc_op_pairs.iter().cloned().collect();
            for chunk in pairs.chunks(100) {
                let ph = vec!["(?, ?)"; chunk.len()].join(", ");
                let sql = format!(
                    "SELECT numdoc, entidad, cosecha \
                     FROM `{}`.`clientes_cuentas` \
                     WHERE (operacion, numdoc) IN ({})",
                    target_schema, ph
                );
                let mut q = sqlx::query(&sql);
                for (numdoc, operacion) in chunk {
                    q = q.bind(operacion).bind(numdoc);
                }
                let rows = q
                    .fetch_all(pool)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{}.clientes_cuentas by op+numdoc", target_schema),
                        source: e,
                    })?;
                for r in rows {
                    let numdoc = decode_opt_str(&r, "numdoc").unwrap_or_default();
                    if numdoc.is_empty() {
                        continue;
                    }
                    let entidad = decode_opt_str(&r, "entidad");
                    let cosecha = decode_opt_str(&r, "cosecha");
                    refs.direct_groups.insert(AffectedClientGroup {
                        numdoc,
                        entidad,
                        cosecha,
                    });
                }
            }
        }

        Ok(refs.direct_groups.into_iter().collect())
    }
}

fn extract_opt_str(obj: &Map<String, Value>, key: &str) -> Option<String> {
    match obj.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

fn extract_non_empty_str(obj: &Map<String, Value>, key: &str) -> Option<String> {
    extract_opt_str(obj, key).filter(|s| !s.is_empty())
}

fn extract_opt_u64(obj: &Map<String, Value>, key: &str) -> Option<u64> {
    match obj.get(key) {
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

fn decode_opt_str(row: &sqlx::mysql::MySqlRow, col: &str) -> Option<String> {
    match row.try_get::<Option<String>, _>(col) {
        Ok(v) => v,
        Err(_) => row
            .try_get::<Option<Vec<u8>>, _>(col)
            .ok()
            .flatten()
            .map(|b| String::from_utf8_lossy(&b).into_owned()),
    }
}
