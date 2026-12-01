use crate::error::{DatabaseError, ReportError, Result};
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
    /// Extrae y valida estrictamente referencias directas (grupos, cuentas, doc+operacion y usuarios)
    /// a partir de imágenes anteriores y posteriores registradas en `crm_sync_cambios`.
    pub fn collect_scope_references_from_changes(
        changes: &[CambioAuditRecord],
    ) -> Result<ResolvedScopeRefs> {
        let mut refs = ResolvedScopeRefs::default();

        for ch in changes {
            let ant_obj = validate_scope_object(
                &ch.alcance_anterior,
                &ch.tabla,
                &ch.fila_id,
                "alcance_anterior",
            )?;
            let nue_obj =
                validate_scope_object(&ch.alcance_nuevo, &ch.tabla, &ch.fila_id, "alcance_nuevo")?;

            match ch.tabla.as_str() {
                "clientes_cuentas" | "asignar_clientes" => match ch.accion.as_str() {
                    "INSERT" => {
                        if nue_obj.is_none() {
                            return Err(invalid_scope(
                                &ch.tabla,
                                &ch.fila_id,
                                "alcance_nuevo",
                                "INSERT sin alcance_nuevo válido",
                            ));
                        }
                    }
                    "DELETE" => {
                        if ant_obj.is_none() {
                            return Err(invalid_scope(
                                &ch.tabla,
                                &ch.fila_id,
                                "alcance_anterior",
                                "DELETE sin alcance_anterior válido",
                            ));
                        }
                    }
                    "UPDATE" => {
                        if ant_obj.is_none() && nue_obj.is_none() {
                            return Err(invalid_scope(
                                &ch.tabla,
                                &ch.fila_id,
                                "alcance_anterior/alcance_nuevo",
                                "UPDATE sin imágenes anterior ni posterior",
                            ));
                        }
                    }
                    other => {
                        return Err(invalid_scope(
                            &ch.tabla,
                            &ch.fila_id,
                            "accion",
                            format!("Acción de auditoría no soportada: '{other}'"),
                        ));
                    }
                },
                "users" if !matches!(ch.accion.as_str(), "INSERT" | "UPDATE" | "DELETE") => {
                    return Err(invalid_scope(
                        &ch.tabla,
                        &ch.fila_id,
                        "accion",
                        format!("Acción de auditoría no soportada: '{}'", ch.accion),
                    ));
                }
                _ => {}
            }

            match ch.tabla.as_str() {
                "clientes_cuentas" => {
                    for (col, scope_opt) in
                        [("alcance_anterior", ant_obj), ("alcance_nuevo", nue_obj)]
                    {
                        if let Some(obj) = scope_opt {
                            if let Some(numdoc) = extract_non_empty_str_strict(
                                obj,
                                "numdoc",
                                &ch.tabla,
                                &ch.fila_id,
                                col,
                            )? {
                                let entidad = extract_opt_str_strict(
                                    obj,
                                    "entidad",
                                    &ch.tabla,
                                    &ch.fila_id,
                                    col,
                                )?;
                                let cosecha = extract_opt_str_strict(
                                    obj,
                                    "cosecha",
                                    &ch.tabla,
                                    &ch.fila_id,
                                    col,
                                )?;
                                refs.direct_groups.insert(AffectedClientGroup {
                                    numdoc: numdoc.clone(),
                                    entidad,
                                    cosecha,
                                });
                                if let Some(operacion) = extract_non_empty_str_strict(
                                    obj,
                                    "operacion",
                                    &ch.tabla,
                                    &ch.fila_id,
                                    col,
                                )? {
                                    refs.doc_op_pairs.insert((numdoc, operacion));
                                }
                            }
                        }
                    }
                }
                "asignar_clientes" => {
                    for (col, scope_opt) in
                        [("alcance_anterior", ant_obj), ("alcance_nuevo", nue_obj)]
                    {
                        if let Some(obj) = scope_opt {
                            // Incluir cambios aprobados o sin campo estado explícito (compatibilidad histórica)
                            let relevant_estado =
                                extract_opt_str_strict(obj, "estado", &ch.tabla, &ch.fila_id, col)?
                                    .map(|e| e == "aprobada")
                                    .unwrap_or(true);
                            if !relevant_estado {
                                continue;
                            }
                            if let Some(cid) = extract_opt_u64_strict(
                                obj,
                                "cliente_cuenta_id",
                                &ch.tabla,
                                &ch.fila_id,
                                col,
                            )? {
                                refs.cuenta_ids.insert(cid);
                            }
                            if let (Some(numdoc), Some(operacion)) = (
                                extract_non_empty_str_strict(
                                    obj,
                                    "numdoc",
                                    &ch.tabla,
                                    &ch.fila_id,
                                    col,
                                )?,
                                extract_non_empty_str_strict(
                                    obj,
                                    "operacion",
                                    &ch.tabla,
                                    &ch.fila_id,
                                    col,
                                )?,
                            ) {
                                refs.doc_op_pairs.insert((numdoc, operacion));
                            }
                        }
                    }
                }
                "users" => {
                    let uid = ch.fila_id.trim().parse::<u64>().map_err(|e| {
                        invalid_scope(
                            &ch.tabla,
                            &ch.fila_id,
                            "fila_id",
                            format!("fila_id numérico inválido para users: {e}"),
                        )
                    })?;

                    let ant_name = match ant_obj {
                        Some(m) => extract_opt_str_strict(
                            m,
                            "name",
                            &ch.tabla,
                            &ch.fila_id,
                            "alcance_anterior",
                        )?,
                        None => None,
                    };
                    let nue_name = match nue_obj {
                        Some(m) => extract_opt_str_strict(
                            m,
                            "name",
                            &ch.tabla,
                            &ch.fila_id,
                            "alcance_nuevo",
                        )?,
                        None => None,
                    };

                    if ch.accion == "UPDATE" {
                        if let (Some(a), Some(n)) = (ant_name, nue_name) {
                            if a == n {
                                continue;
                            }
                        }
                    }
                    refs.user_ids.insert(uid);
                }
                _ => {}
            }
        }

        Ok(refs)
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
                let tabla = decode_required_str_or_bytes(&row, "tabla", control_db)?;
                let fila_id = decode_required_str_or_bytes(&row, "fila_id", control_db)?;
                let accion = decode_required_str_or_bytes(&row, "accion", control_db)?;
                let alcance_anterior =
                    decode_optional_scope_json(&row, "alcance_anterior", &tabla, &fila_id)?;
                let alcance_nuevo =
                    decode_optional_scope_json(&row, "alcance_nuevo", &tabla, &fila_id)?;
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

        let mut refs = Self::collect_scope_references_from_changes(&changes)?;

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
                    if let Some(cid) =
                        r.try_get::<Option<u64>, _>("cliente_cuenta_id")
                            .map_err(|e| DatabaseError::QueryFailed {
                                target: format!(
                                    "{}.asignar_clientes.cliente_cuenta_id",
                                    target_schema
                                ),
                                source: e,
                            })?
                    {
                        refs.cuenta_ids.insert(cid);
                    }
                    let numdoc =
                        decode_opt_str_strict(&r, "numdoc", target_schema)?.unwrap_or_default();
                    let operacion =
                        decode_opt_str_strict(&r, "operacion", target_schema)?.unwrap_or_default();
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
                    let numdoc =
                        decode_opt_str_strict(&r, "numdoc", target_schema)?.unwrap_or_default();
                    if numdoc.is_empty() {
                        continue;
                    }
                    let entidad = decode_opt_str_strict(&r, "entidad", target_schema)?;
                    let cosecha = decode_opt_str_strict(&r, "cosecha", target_schema)?;
                    refs.direct_groups.insert(AffectedClientGroup {
                        numdoc: numdoc.clone(),
                        entidad,
                        cosecha,
                    });
                    if let Some(operacion) = decode_opt_str_strict(&r, "operacion", target_schema)?
                    {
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
                    let numdoc =
                        decode_opt_str_strict(&r, "numdoc", target_schema)?.unwrap_or_default();
                    if numdoc.is_empty() {
                        continue;
                    }
                    let entidad = decode_opt_str_strict(&r, "entidad", target_schema)?;
                    let cosecha = decode_opt_str_strict(&r, "cosecha", target_schema)?;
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

fn invalid_scope(
    tabla: &str,
    fila_id: &str,
    column: &str,
    details: impl Into<String>,
) -> crate::error::SyncAppError {
    ReportError::InvalidAuditScope {
        tabla: tabla.to_string(),
        fila_id: fila_id.to_string(),
        column: column.to_string(),
        details: details.into(),
    }
    .into()
}

fn validate_scope_object<'a>(
    scope_opt: &'a Option<Value>,
    tabla: &str,
    fila_id: &str,
    column: &str,
) -> Result<Option<&'a Map<String, Value>>> {
    match scope_opt {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(obj)) => Ok(Some(obj)),
        Some(other) => Err(invalid_scope(
            tabla,
            fila_id,
            column,
            format!("Se esperaba objeto JSON, recibido: {other}"),
        )),
    }
}

fn decode_optional_scope_json(
    row: &sqlx::mysql::MySqlRow,
    col: &str,
    tabla: &str,
    fila_id: &str,
) -> Result<Option<Value>> {
    let val = match row.try_get::<Option<Value>, _>(col) {
        Ok(v) => v,
        Err(val_err) => match row.try_get::<Option<String>, _>(col) {
            Ok(None) => None,
            Ok(Some(s)) => {
                let parsed = serde_json::from_str::<Value>(&s).map_err(|e| {
                    invalid_scope(
                        tabla,
                        fila_id,
                        col,
                        format!("JSON inválido al decodificar texto: {e}"),
                    )
                })?;
                Some(parsed)
            }
            Err(_) => match row.try_get::<Option<Vec<u8>>, _>(col) {
                Ok(None) => None,
                Ok(Some(bytes)) => {
                    let parsed = serde_json::from_slice::<Value>(&bytes).map_err(|e| {
                        invalid_scope(
                            tabla,
                            fila_id,
                            col,
                            format!("JSON inválido al decodificar bytes: {e}"),
                        )
                    })?;
                    Some(parsed)
                }
                Err(_) => {
                    return Err(invalid_scope(
                        tabla,
                        fila_id,
                        col,
                        format!("Error decodificando columna SQL: {val_err}"),
                    ));
                }
            },
        },
    };

    match val {
        None | Some(Value::Null) => Ok(None),
        Some(v @ Value::Object(_)) => Ok(Some(v)),
        Some(other) => Err(invalid_scope(
            tabla,
            fila_id,
            col,
            format!("Valor JSON inesperado (se esperaba objeto o NULL): {other}"),
        )),
    }
}

fn decode_required_str_or_bytes(
    row: &sqlx::mysql::MySqlRow,
    col: &str,
    control_db: &str,
) -> Result<String> {
    match row.try_get::<String, _>(col) {
        Ok(s) => Ok(s),
        Err(_) => match row.try_get::<Vec<u8>, _>(col) {
            Ok(b) => String::from_utf8(b).map_err(|e| {
                invalid_scope(
                    control_db,
                    "?",
                    col,
                    format!("Secuencia UTF-8 inválida en {col}: {e}"),
                )
            }),
            Err(e) => Err(DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_cambios.{}", control_db, col),
                source: e,
            }
            .into()),
        },
    }
}

fn extract_opt_str_strict(
    obj: &Map<String, Value>,
    key: &str,
    tabla: &str,
    fila_id: &str,
    column: &str,
) -> Result<Option<String>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(Value::Number(n)) => Ok(Some(n.to_string())),
        Some(other) => Err(invalid_scope(
            tabla,
            fila_id,
            column,
            format!("Campo '{key}' inválido (se esperaba cadena/número): {other}"),
        )),
    }
}

fn extract_non_empty_str_strict(
    obj: &Map<String, Value>,
    key: &str,
    tabla: &str,
    fila_id: &str,
    column: &str,
) -> Result<Option<String>> {
    Ok(extract_opt_str_strict(obj, key, tabla, fila_id, column)?.filter(|s| !s.is_empty()))
}

fn extract_opt_u64_strict(
    obj: &Map<String, Value>,
    key: &str,
    tabla: &str,
    fila_id: &str,
    column: &str,
) -> Result<Option<u64>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n.as_u64().map(Some).ok_or_else(|| {
            invalid_scope(
                tabla,
                fila_id,
                column,
                format!("Campo numérico '{key}' fuera de rango u64: {n}"),
            )
        }),
        Some(Value::String(s)) => s.trim().parse::<u64>().map(Some).map_err(|e| {
            invalid_scope(
                tabla,
                fila_id,
                column,
                format!("Campo '{key}' no numérico ('{s}'): {e}"),
            )
        }),
        Some(other) => Err(invalid_scope(
            tabla,
            fila_id,
            column,
            format!("Campo '{key}' inválido (se esperaba entero positivo): {other}"),
        )),
    }
}

fn decode_opt_str_strict(
    row: &sqlx::mysql::MySqlRow,
    col: &str,
    target_schema: &str,
) -> Result<Option<String>> {
    match row.try_get::<Option<String>, _>(col) {
        Ok(v) => Ok(v),
        Err(_) => match row.try_get::<Option<Vec<u8>>, _>(col) {
            Ok(Some(b)) => String::from_utf8(b).map(Some).map_err(|e| {
                invalid_scope(
                    target_schema,
                    "?",
                    col,
                    format!("Secuencia UTF-8 inválida en {col}: {e}"),
                )
            }),
            Ok(None) => Ok(None),
            Err(e) => Err(DatabaseError::QueryFailed {
                target: format!("{}.{}", target_schema, col),
                source: e,
            }
            .into()),
        },
    }
}
