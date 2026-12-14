use crate::error::{DatabaseError, ReportError, Result};
use crate::reports::PeriodManager;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, Row};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

pub const DEFAULT_INTERNAL_ADVISOR_META: &str = "38000.00";
pub const ASIGNACIONES_COOPERATIVE_LOCK: &str = "kp_reportes_asignaciones_carga";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum CanalObjetivo {
    Asesor,
    Empresa,
}

impl CanalObjetivo {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Asesor => "ASESOR",
            Self::Empresa => "EMPRESA",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ASESOR" | "INTERNO" => Some(Self::Asesor),
            "EMPRESA" | "ESTUDIO" | "EXTERNO" => Some(Self::Empresa),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CategoriaMc {
    #[serde(rename = "CD+")]
    CdPlus,
    #[serde(rename = "CD-")]
    CdMinus,
    #[serde(rename = "CI")]
    Ci,
    #[serde(rename = "NC")]
    Nc,
    #[serde(rename = "SG")]
    Sg,
}

impl CategoriaMc {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CdPlus => "CD+",
            Self::CdMinus => "CD-",
            Self::Ci => "CI",
            Self::Nc => "NC",
            Self::Sg => "SG",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CD+" => Some(Self::CdPlus),
            "CD-" => Some(Self::CdMinus),
            "CI" => Some(Self::Ci),
            "NC" => Some(Self::Nc),
            "SG" => Some(Self::Sg),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaObjectiveSpec {
    pub periodo: u32,
    pub canal: CanalObjetivo,
    pub gestor: String,
    pub cosecha: Option<String>,
    pub meta_objetivo: Decimal,
    pub confirmado: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaValidationDiagnostic {
    pub severity: String,
    pub code: String,
    pub group_key: String,
    pub detail: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AsignacionesV2Summary {
    pub periodo: u32,
    pub dry_run: bool,
    pub registros_asignacion: u64,
    pub documentos_unicos: u64,
    pub cuentas_apertura: u64,
    pub capital_total: Decimal,
    pub pagos_historicos_filas: u64,
    pub pagos_acumulado_total: Decimal,
    pub pagos_conciliados: bool,
    pub registros_meta_cero: u64,
    pub registros_meta_distribuida: u64,
    pub suma_metas_asignadas: Decimal,
    pub suma_objetivos_grupos: Decimal,
    pub registros_situacion_pendiente: u64,
    pub diagnostics: Vec<MetaValidationDiagnostic>,
    pub elapsed_ms: u128,
}

/// Normaliza cadenas de gestores para comparaciones insensibles a tildes y mayúsculas.
pub fn normalize_label(raw: &str) -> String {
    raw.trim()
        .to_uppercase()
        .replace('Á', "A")
        .replace('É', "E")
        .replace('Í', "I")
        .replace('Ó', "O")
        .replace('Ú', "U")
        .replace('Ñ', "N")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Determina si un gestor debe recibir obligatoriamente `META = 0.00` (nunca `NULL`).
pub fn is_zero_meta_gestor(gestor: &str) -> bool {
    let norm = normalize_label(gestor);
    if norm.is_empty() || norm == "SIN ASIGNAR" {
        return true;
    }
    if norm == "BOLSA" || norm.starts_with("BOLSA ") || norm.contains(" BOLSA") {
        return true;
    }
    matches!(
        norm.as_str(),
        "MONTOS=<250"
            | "MONTOS <= 250"
            | "MONTOS MENORES"
            | "MONTOS PEQUENOS"
            | "FALLECIDO"
            | "FALLECIDOS"
            | "ARMANDO CAMONES"
            | "GISELLA GAONA"
    )
}

/// Determina si un gestor o cartera está excluido de la asignación operativa activa.
pub fn is_excluded_operational_gestor(gestor: &str) -> bool {
    let norm = normalize_label(gestor);
    if norm.contains("SEMBRANDO") {
        return true;
    }
    matches!(
        norm.as_str(),
        "CANCELADOS"
            | "CANCELADO"
            | "CONSORCIO DE ABOGADOS DEL PERU"
            | "RECUPERA ASOCIADOS"
            | "FINANCOBRO"
    )
}

/// Devuelve los `count` periodos `YYYYMM` estrictamente anteriores a `periodo`, en orden ascendente.
/// Maneja correctamente cruces de año (p. ej. `202701` -> `[202607..202612]`).
pub fn previous_n_periods(periodo: u32, count: usize) -> Result<Vec<u32>> {
    if !PeriodManager::is_valid_yyyymm(periodo) {
        return Err(ReportError::InvalidPeriod(periodo).into());
    }
    let mut year = (periodo / 100) as i32;
    let mut month = (periodo % 100) as i32;
    let mut result = Vec::with_capacity(count);
    for _ in 0..count {
        month -= 1;
        if month == 0 {
            month = 12;
            year -= 1;
        }
        result.push((year as u32) * 100 + (month as u32));
    }
    result.reverse();
    Ok(result)
}

/// Calcula los años dinámicos para acumulados históricos desde `start_year` (2019) hasta el año del periodo.
pub fn dynamic_payment_years(periodo: u32, start_year: u32) -> Result<Vec<u32>> {
    if !PeriodManager::is_valid_yyyymm(periodo) {
        return Err(ReportError::InvalidPeriod(periodo).into());
    }
    let end_year = periodo / 100;
    if end_year < start_year {
        return Ok(Vec::new());
    }
    Ok((start_year..=end_year).collect())
}

/// Valida que no existan objetivos duplicados (general + por cosecha) para un mismo
/// `(periodo, canal, gestor)` ni importes negativos, y reporta objetivos pendientes de confirmación.
pub fn validate_meta_objectives(
    objectives: &[MetaObjectiveSpec],
) -> Result<Vec<MetaValidationDiagnostic>> {
    let mut diagnostics = Vec::new();
    let mut seen_exact: HashSet<(u32, CanalObjetivo, String, String)> = HashSet::new();
    let mut has_general: HashSet<(u32, CanalObjetivo, String)> = HashSet::new();
    let mut has_cosecha: HashSet<(u32, CanalObjetivo, String)> = HashSet::new();

    for obj in objectives {
        if obj.meta_objetivo < Decimal::ZERO {
            return Err(ReportError::ExecutionFailed(format!(
                "Meta negativa inválida ({}) para gestor '{}' en periodo {}",
                obj.meta_objetivo, obj.gestor, obj.periodo
            ))
            .into());
        }
        let g_norm = normalize_label(&obj.gestor);
        let c_norm = obj
            .cosecha
            .as_deref()
            .map(normalize_label)
            .unwrap_or_default();
        if !seen_exact.insert((obj.periodo, obj.canal, g_norm.clone(), c_norm.clone())) {
            return Err(ReportError::ExecutionFailed(format!(
                "Objetivo de meta duplicado para ({}, {}, '{}', '{}')",
                obj.periodo,
                obj.canal.as_str(),
                obj.gestor,
                c_norm
            ))
            .into());
        }
        let base_key = (obj.periodo, obj.canal, g_norm.clone());
        if c_norm.is_empty() {
            has_general.insert(base_key);
        } else {
            has_cosecha.insert(base_key);
        }
        if !obj.confirmado {
            diagnostics.push(MetaValidationDiagnostic {
                severity: "WARN".into(),
                code: "META_UNCONFIRMED".into(),
                group_key: format!(
                    "{}|{}|{}|{}",
                    obj.periodo,
                    obj.canal.as_str(),
                    g_norm,
                    c_norm
                ),
                detail: format!(
                    "Objetivo registrado ({}) pendiente de confirmación comercial",
                    obj.meta_objetivo
                ),
            });
        }
    }

    if let Some(conflict) = has_general.intersection(&has_cosecha).next() {
        return Err(ReportError::ExecutionFailed(format!(
            "Configuración inconsistente: existen metas generales y por cosecha simultáneas para ({}, {}, '{}')",
            conflict.0,
            conflict.1.as_str(),
            conflict.2
        ))
        .into());
    }

    Ok(diagnostics)
}

/// Distribución proporcional exacta a céntimos con ajuste determinista de redondeo:
/// `META_CLIENTE = META_GRUPO * CAPITAL_CLIENTE / CAPITAL_TOTAL_GRUPO`
/// Garantiza `SUM(META_CLIENTE) == META_GRUPO` al céntimo exacto (`0.00` diferencia).
pub fn distribute_group_meta(
    meta_grupo: Decimal,
    clients: &[(u64, Decimal)],
) -> Result<Vec<(u64, Decimal)>> {
    let meta_rounded = meta_grupo.round_dp(2);
    if meta_rounded < Decimal::ZERO {
        return Err(ReportError::ExecutionFailed(format!(
            "META_GRUPO no puede ser negativa: {}",
            meta_grupo
        ))
        .into());
    }
    if clients.is_empty() {
        return Ok(Vec::new());
    }
    if meta_rounded.is_zero() {
        return Ok(clients
            .iter()
            .map(|(id, _)| (*id, Decimal::new(0, 2)))
            .collect());
    }

    let total_capital: Decimal = clients.iter().map(|(_, c)| *c).sum();
    if total_capital <= Decimal::ZERO {
        return Err(ReportError::ExecutionFailed(
            "Grupo sin capital positivo: imposible distribuir meta proporcional".into(),
        )
        .into());
    }

    let hundred = Decimal::from(100);
    let target_cents: i64 = (meta_rounded * hundred)
        .round_dp(0)
        .to_i64()
        .ok_or_else(|| {
            ReportError::ExecutionFailed("Desbordamiento convirtiendo META_GRUPO a céntimos".into())
        })?;

    struct WorkItem {
        id: u64,
        capital: Decimal,
        base_cents: i64,
        remainder: Decimal,
    }

    let mut items: Vec<WorkItem> = Vec::with_capacity(clients.len());
    let mut sum_cents: i64 = 0;

    for &(id, capital) in clients {
        if capital < Decimal::ZERO {
            return Err(ReportError::ExecutionFailed(format!(
                "Capital negativo ({}) en cliente {}",
                capital, id
            ))
            .into());
        }
        let exact_cents = (meta_rounded * capital * hundred) / total_capital;
        let floored = exact_cents.floor();
        let base_cents = floored.to_i64().ok_or_else(|| {
            ReportError::ExecutionFailed("Desbordamiento en céntimos de cliente".into())
        })?;
        let remainder = exact_cents - floored;
        sum_cents += base_cents;
        items.push(WorkItem {
            id,
            capital,
            base_cents,
            remainder,
        });
    }

    let diff_cents = target_cents - sum_cents;
    if diff_cents > 0 {
        // Orden determinista: mayor residuo fraccionario, mayor capital, menor id
        let mut order: Vec<usize> = (0..items.len()).collect();
        order.sort_by(|&a, &b| {
            items[b]
                .remainder
                .cmp(&items[a].remainder)
                .then_with(|| items[b].capital.cmp(&items[a].capital))
                .then_with(|| items[a].id.cmp(&items[b].id))
        });
        for idx in order.into_iter().take(diff_cents as usize) {
            items[idx].base_cents += 1;
        }
    } else if diff_cents < 0 {
        let mut order: Vec<usize> = (0..items.len()).collect();
        order.sort_by(|&a, &b| {
            items[a]
                .remainder
                .cmp(&items[b].remainder)
                .then_with(|| items[a].capital.cmp(&items[b].capital))
                .then_with(|| items[b].id.cmp(&items[a].id))
        });
        for idx in order.into_iter().take((-diff_cents) as usize) {
            items[idx].base_cents -= 1;
        }
    }

    Ok(items
        .into_iter()
        .map(|it| (it.id, Decimal::new(it.base_cents, 2)))
        .collect())
}

/// Generador mensual independiente de Asignaciones V2.
/// Opera sobre `kp_reportes` sin interferir con el motor CDC de 5 minutos, respetando
/// el bloqueo cooperativo `kp_reportes_asignaciones_carga` y el bloqueo de periodos históricos.
pub struct AsignacionesV2Generator;

impl AsignacionesV2Generator {
    pub async fn run(
        target_pool: &MySqlPool,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
        active_period_lima: u32,
        is_dry_run: bool,
    ) -> Result<AsignacionesV2Summary> {
        let start = Instant::now();

        if !PeriodManager::is_valid_yyyymm(periodo) {
            return Err(ReportError::InvalidPeriod(periodo).into());
        }
        if PeriodManager::is_historical(periodo, active_period_lima) {
            return Err(ReportError::ExecutionFailed(format!(
                "Periodo histórico {} bloqueado (periodo activo America/Lima: {}): prohibido modificar periodos históricos",
                periodo, active_period_lima
            ))
            .into());
        }

        // Adquirir bloqueo cooperativo en conexión dedicada para todo el proceso
        let mut lock_conn =
            target_pool
                .acquire()
                .await
                .map_err(|e| DatabaseError::ConnectionFailed {
                    target: format!("{reports_db} (lock asignaciones v2)"),
                    source: e,
                })?;

        let lock_acquired: Option<i32> = sqlx::query("SELECT GET_LOCK(?, 0)")
            .bind(ASIGNACIONES_COOPERATIVE_LOCK)
            .fetch_one(&mut *lock_conn)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: ASIGNACIONES_COOPERATIVE_LOCK.into(),
                source: e,
            })?
            .try_get(0)
            .unwrap_or(None);

        if lock_acquired != Some(1) {
            return Err(ReportError::ExecutionFailed(format!(
                "No se pudo adquirir el bloqueo cooperativo '{}': existe otro proceso activo",
                ASIGNACIONES_COOPERATIVE_LOCK
            ))
            .into());
        }

        let exec_res =
            Self::run_locked(target_pool, replica_schema, reports_db, periodo, is_dry_run).await;

        let _ = sqlx::query("SELECT RELEASE_LOCK(?)")
            .bind(ASIGNACIONES_COOPERATIVE_LOCK)
            .fetch_one(&mut *lock_conn)
            .await;

        exec_res.map(|mut s| {
            s.elapsed_ms = start.elapsed().as_millis();
            s
        })
    }

    async fn run_locked(
        target_pool: &MySqlPool,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
        is_dry_run: bool,
    ) -> Result<AsignacionesV2Summary> {
        let mut summary = AsignacionesV2Summary {
            periodo,
            dry_run: is_dry_run,
            ..Default::default()
        };

        // 1. Verificar tabla de exclusiones dinámica para el periodo
        let exclusions_table = PeriodManager::exclusions_table_name(periodo);
        let excl_exists: i64 = sqlx::query(
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
        )
        .bind(reports_db)
        .bind(&exclusions_table)
        .fetch_one(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.{exclusions_table}"),
            source: e,
        })?
        .get(0);

        if excl_exists == 0 {
            return Err(ReportError::ExecutionFailed(format!(
                "Falta tabla de exclusiones '{}.{}' para el periodo {}",
                reports_db, exclusions_table, periodo
            ))
            .into());
        }

        // 2. Cargar catálogo MC (SITUACION -> MC)
        let mc_rows = sqlx::query(&format!(
            "SELECT situacion, mc FROM `{reports_db}`.`asignaciones_catalogo_mc` WHERE activo = 1"
        ))
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_catalogo_mc"),
            source: e,
        })?;
        let mut mc_catalog: HashMap<String, String> = HashMap::new();
        for r in mc_rows {
            let sit: String = r.get("situacion");
            let mc: String = r.get("mc");
            if let Some(valid_mc) = CategoriaMc::parse(&mc) {
                mc_catalog.insert(normalize_label(&sit), valid_mc.as_str().to_string());
            }
        }

        // 3. Cargar y validar objetivos de metas del periodo
        let obj_rows = sqlx::query(&format!(
            "SELECT periodo, canal, gestor, cosecha, meta_objetivo, confirmado \
             FROM `{reports_db}`.`asignaciones_metas_objetivos` \
             WHERE periodo = ? AND activo = 1"
        ))
        .bind(periodo)
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_metas_objetivos"),
            source: e,
        })?;

        let mut objectives: Vec<MetaObjectiveSpec> = Vec::with_capacity(obj_rows.len());
        for r in obj_rows {
            let canal_str: String = r.get("canal");
            let canal = CanalObjetivo::parse(&canal_str).ok_or_else(|| {
                ReportError::ExecutionFailed(format!(
                    "Canal inválido '{}' en asignaciones_metas_objetivos",
                    canal_str
                ))
            })?;
            let gestor: String = r.get("gestor");
            let cosecha: Option<String> = r.try_get("cosecha").ok().flatten();
            let cosecha_clean = cosecha.and_then(|c| {
                let t = c.trim().to_string();
                if t.is_empty() {
                    None
                } else {
                    Some(t)
                }
            });
            let meta_objetivo: Decimal = r.get("meta_objetivo");
            let confirmado_i: i8 = r.try_get("confirmado").unwrap_or(1);
            objectives.push(MetaObjectiveSpec {
                periodo,
                canal,
                gestor,
                cosecha: cosecha_clean,
                meta_objetivo,
                confirmado: confirmado_i != 0,
            });
        }
        summary
            .diagnostics
            .extend(validate_meta_objectives(&objectives)?);

        // 4. Cargar exclusiones existentes del periodo (para nunca reincorporar operaciones excluidas)
        let excl_rows = sqlx::query(&format!(
            "SELECT DOCUMENTO, COALESCE(ENTIDAD, '') AS ENTIDAD, COALESCE(COSECHA, '') AS COSECHA \
             FROM `{reports_db}`.`{exclusions_table}` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.{exclusions_table}"),
            source: e,
        })?;
        let mut excluded_keys: HashSet<(String, String, String)> = HashSet::new();
        for r in excl_rows {
            let doc: String = r.get("DOCUMENTO");
            let ent: String = r.get("ENTIDAD");
            let cos: String = r.get("COSECHA");
            excluded_keys.insert((doc, ent, cos));
        }

        // 5. Leer asignaciones existentes del periodo (si ya fue publicado, preservando GESTOR_ASIGNADO y SITUACION)
        let existing_asig = sqlx::query(&format!(
            "SELECT ID, DOCUMENTO, COALESCE(ENTIDAD, '') AS ENTIDAD, COALESCE(COSECHA, '') AS COSECHA, \
                    GESTOR_ASIGNADO, NUEVO_GESTOR, FLG_CUENTAS, DEUDA_CAPITAL, \
                    COALESCE(CANAL, 'ASESOR') AS CANAL, SITUACION \
             FROM `{reports_db}`.`asignaciones` \
             WHERE PERIODO = ? ORDER BY ID ASC"
        ))
        .bind(periodo)
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones"),
            source: e,
        })?;

        let mut tx = target_pool
            .begin()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: format!("{reports_db} asignaciones_v2 tx"),
                source: e,
            })?;

        // Si el periodo aún no tiene filas en `asignaciones`, generarlo desde `clientes_cuentas` + `asignar_clientes`
        if existing_asig.is_empty() {
            let insert_sql = format!(
                "INSERT INTO `{reports_db}`.`asignaciones` \
                 (PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, FLG_CUENTAS, DEUDA_CAPITAL, ACUM_PAGO, META, SEGMENTO, SUBSEGMENTO, SITUACION, MC, CANAL) \
                 SELECT \
                     ? AS PERIODO, \
                     cc.numdoc AS DOCUMENTO, \
                     COALESCE(cc.entidad, '') AS ENTIDAD, \
                     COALESCE(cc.cosecha, '') AS COSECHA, \
                     COALESCE(MAX(g.gestor_nombre), 'SIN ASIGNAR') AS GESTOR_ASIGNADO, \
                     COALESCE(MAX(g.gestor_nombre), 'SIN ASIGNAR') AS NUEVO_GESTOR, \
                     COUNT(DISTINCT cc.id) AS FLG_CUENTAS, \
                     COALESCE(SUM(COALESCE(cc.deuda_capital, 0.00)), 0.00) AS DEUDA_CAPITAL, \
                     0.00 AS ACUM_PAGO, \
                     0.00 AS META, \
                     NULL AS SEGMENTO, \
                     NULL AS SUBSEGMENTO, \
                     NULL AS SITUACION, \
                     NULL AS MC, \
                     'ASESOR' AS CANAL \
                 FROM `{replica_schema}`.`clientes_cuentas` cc \
                 LEFT JOIN ( \
                     SELECT \
                         ac.cliente_cuenta_id, \
                         ac.numdoc, \
                         ac.operacion, \
                         COALESCE(NULLIF(TRIM(u.name), ''), NULLIF(TRIM(ac.name), '')) AS gestor_nombre \
                     FROM `{replica_schema}`.`asignar_clientes` ac \
                     LEFT JOIN `{replica_schema}`.`users` u ON u.id = ac.asesor_destino_user_id \
                     WHERE ac.estado = 'aprobada' \
                 ) g ON (g.cliente_cuenta_id = cc.id OR (g.cliente_cuenta_id IS NULL AND g.numdoc = cc.numdoc AND g.operacion = cc.operacion)) \
                 WHERE cc.numdoc IS NOT NULL AND TRIM(cc.numdoc) <> '' \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM `{reports_db}`.`{exclusions_table}` ex \
                       WHERE ex.PERIODO = ? \
                         AND ex.DOCUMENTO = cc.numdoc \
                         AND COALESCE(ex.ENTIDAD, '') = COALESCE(cc.entidad, '') \
                         AND COALESCE(ex.COSECHA, '') = COALESCE(cc.cosecha, '') \
                   ) \
                 GROUP BY cc.numdoc, COALESCE(cc.entidad, ''), COALESCE(cc.cosecha, '') \
                 HAVING COALESCE(MAX(g.gestor_nombre), 'SIN ASIGNAR') NOT IN ('Cancelados', 'Cancelado', 'Consorcio De Abogados Del Perú', 'Recupera Asociados', 'FinanCobro') \
                    AND COALESCE(MAX(g.gestor_nombre), 'SIN ASIGNAR') NOT LIKE '%Sembrando%'"
            );
            sqlx::query(&insert_sql)
                .bind(periodo)
                .bind(periodo)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones insert"),
                    source: e,
                })?;
        }

        // 6. Cargar estado vigente de `asignaciones` para el periodo dentro de la transacción
        let asig_rows = sqlx::query(&format!(
            "SELECT ID, DOCUMENTO, COALESCE(ENTIDAD, '') AS ENTIDAD, COALESCE(COSECHA, '') AS COSECHA, \
                    GESTOR_ASIGNADO, NUEVO_GESTOR, FLG_CUENTAS, DEUDA_CAPITAL, \
                    COALESCE(CANAL, 'ASESOR') AS CANAL, SITUACION \
             FROM `{reports_db}`.`asignaciones` \
             WHERE PERIODO = ? ORDER BY ID ASC"
        ))
        .bind(periodo)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones read"),
            source: e,
        })?;

        struct AsigRow {
            id: u64,
            documento: String,
            entidad: String,
            cosecha: String,
            gestor_vigente: String,
            canal: CanalObjetivo,
            capital: Decimal,
            situacion: Option<String>,
        }

        let mut rows: Vec<AsigRow> = Vec::with_capacity(asig_rows.len());
        let mut unique_docs: HashSet<String> = HashSet::new();

        for r in asig_rows {
            let id: u64 = r.get("ID");
            let documento: String = r.get("DOCUMENTO");
            let entidad: String = r.get("ENTIDAD");
            let cosecha: String = r.get("COSECHA");
            if excluded_keys.contains(&(documento.clone(), entidad.clone(), cosecha.clone())) {
                continue;
            }
            let gestor_asig: String = r.get("GESTOR_ASIGNADO");
            let nuevo_gestor: Option<String> = r.try_get("NUEVO_GESTOR").ok().flatten();
            let gestor_vigente = nuevo_gestor
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(gestor_asig.trim())
                .to_string();
            if is_excluded_operational_gestor(&gestor_vigente) {
                continue;
            }
            let canal_raw: String = r.get("CANAL");
            let canal = CanalObjetivo::parse(&canal_raw).unwrap_or(CanalObjetivo::Asesor);
            let capital: Decimal = r.get("DEUDA_CAPITAL");
            let situacion: Option<String> = r.try_get("SITUACION").ok().flatten();

            unique_docs.insert(documento.clone());
            summary.capital_total += capital;
            rows.push(AsigRow {
                id,
                documento,
                entidad,
                cosecha,
                gestor_vigente,
                canal,
                capital,
                situacion,
            });
        }

        summary.registros_asignacion = rows.len() as u64;
        summary.documentos_unicos = unique_docs.len() as u64;

        // 7. Reconstruir `asignaciones_cuentas_apertura` de forma idempotente para `periodo`
        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_cuentas_apertura` WHERE periodo = ?"
        ))
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_cuentas_apertura delete"),
            source: e,
        })?;

        let apertura_res = sqlx::query(&format!(
            "INSERT INTO `{reports_db}`.`asignaciones_cuentas_apertura` \
             (periodo, reporte_id, cliente_cuenta_id, documento, operacion, entidad, cosecha, deuda_capital, deuda_total, gestor_apertura) \
             SELECT \
                 a.PERIODO, \
                 a.ID, \
                 cc.id, \
                 cc.numdoc, \
                 COALESCE(cc.operacion, ''), \
                 COALESCE(cc.entidad, ''), \
                 COALESCE(cc.cosecha, ''), \
                 COALESCE(cc.deuda_capital, 0.00), \
                 COALESCE(cc.deuda_total, 0.00), \
                 a.GESTOR_ASIGNADO \
             FROM `{reports_db}`.`asignaciones` a \
             INNER JOIN `{replica_schema}`.`clientes_cuentas` cc \
                 ON cc.numdoc = a.DOCUMENTO \
                AND COALESCE(cc.entidad, '') = COALESCE(a.ENTIDAD, '') \
                AND COALESCE(cc.cosecha, '') = COALESCE(a.COSECHA, '') \
             WHERE a.PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_cuentas_apertura insert"),
            source: e,
        })?;
        summary.cuentas_apertura = apertura_res.rows_affected();

        // 8. Reconstruir `asignaciones_pagos_historicos` normalizado (desde 2019, sin duplicar por operaciones múltiples)
        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_pagos_historicos` WHERE periodo_asignacion = ?"
        ))
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_historicos delete"),
            source: e,
        })?;

        // Deduplicación estricta por `pagos.id` usando subconsulta con DISTINCT `(a.ID, p.id)`
        let pagos_hist_res = sqlx::query(&format!(
            "INSERT INTO `{reports_db}`.`asignaciones_pagos_historicos` \
             (periodo_asignacion, reporte_id, periodo_pago, anio_pago, monto_pagado, cantidad_pagos, ultima_fecha_pago) \
             SELECT \
                 ? AS periodo_asignacion, \
                 dedup.reporte_id, \
                 CAST(DATE_FORMAT(dedup.fecha, '%Y%m') AS UNSIGNED) AS periodo_pago, \
                 YEAR(dedup.fecha) AS anio_pago, \
                 COALESCE(SUM(COALESCE(dedup.monto_pagado, 0.00)), 0.00) AS monto_pagado, \
                 COUNT(*) AS cantidad_pagos, \
                 MAX(dedup.fecha) AS ultima_fecha_pago \
             FROM ( \
                 SELECT DISTINCT \
                     a.ID AS reporte_id, \
                     p.id AS pago_id, \
                     p.fecha, \
                     p.monto_pagado \
                 FROM `{reports_db}`.`asignaciones` a \
                 INNER JOIN `{replica_schema}`.`pagos` p \
                     ON p.numdoc = a.DOCUMENTO \
                    AND (p.entidad IS NULL OR p.entidad = '' OR COALESCE(a.ENTIDAD, '') = '' OR p.entidad = a.ENTIDAD) \
                    AND (p.cosecha IS NULL OR p.cosecha = '' OR COALESCE(a.COSECHA, '') = '' OR p.cosecha = a.COSECHA) \
                 WHERE a.PERIODO = ? \
                   AND p.fecha IS NOT NULL \
                   AND YEAR(p.fecha) >= 2019 \
                   AND CAST(DATE_FORMAT(p.fecha, '%Y%m') AS UNSIGNED) <= ? \
             ) dedup \
             GROUP BY dedup.reporte_id, CAST(DATE_FORMAT(dedup.fecha, '%Y%m') AS UNSIGNED), YEAR(dedup.fecha)"
        ))
        .bind(periodo)
        .bind(periodo)
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_historicos insert"),
            source: e,
        })?;
        summary.pagos_historicos_filas = pagos_hist_res.rows_affected();

        // Actualizar acumulados dinámicos (6M anteriores, parcial del periodo, total, última fecha y estado de pago)
        let prev_6 = previous_n_periods(periodo, 6)?;
        let prev_6_min = *prev_6.first().unwrap_or(&periodo);
        let prev_6_max = *prev_6.last().unwrap_or(&periodo);

        sqlx::query(&format!(
            "UPDATE `{reports_db}`.`asignaciones` a \
             LEFT JOIN ( \
                 SELECT \
                     reporte_id, \
                     COALESCE(SUM(monto_pagado), 0.00) AS total_pago, \
                     COALESCE(SUM(CASE WHEN periodo_pago BETWEEN ? AND ? THEN monto_pagado ELSE 0.00 END), 0.00) AS pago_6m, \
                     COALESCE(SUM(CASE WHEN periodo_pago = ? THEN monto_pagado ELSE 0.00 END), 0.00) AS pago_parcial, \
                     MAX(ultima_fecha_pago) AS ult_fecha \
                 FROM `{reports_db}`.`asignaciones_pagos_historicos` \
                 WHERE periodo_asignacion = ? \
                 GROUP BY reporte_id \
             ) ph ON ph.reporte_id = a.ID \
             SET a.ACUM_PAGO = COALESCE(ph.total_pago, 0.00), \
                 a.ACUM_PAGO_6M = COALESCE(ph.pago_6m, 0.00), \
                 a.ACUM_PAGO_PARCIAL = COALESCE(ph.pago_parcial, 0.00), \
                 a.FECHA_ULTIMO_PAGO = ph.ult_fecha, \
                 a.ESTADO_PAGO = CASE \
                     WHEN COALESCE(ph.pago_parcial, 0.00) > 0 THEN 'CON PAGO EN PERIODO' \
                     WHEN COALESCE(ph.total_pago, 0.00) > 0 THEN 'CON PAGO HISTORICO' \
                     ELSE 'SIN PAGOS' \
                 END \
             WHERE a.PERIODO = ?"
        ))
        .bind(prev_6_min)
        .bind(prev_6_max)
        .bind(periodo)
        .bind(periodo)
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones update pagos"),
            source: e,
        })?;

        // Conciliación de pagos entre `asignaciones_pagos_historicos` y `asignaciones.ACUM_PAGO`
        let sum_hist: Decimal = sqlx::query(&format!(
            "SELECT COALESCE(SUM(monto_pagado), 0.00) FROM `{reports_db}`.`asignaciones_pagos_historicos` WHERE periodo_asignacion = ?"
        ))
        .bind(periodo)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_historicos sum"),
            source: e,
        })?
        .get(0);

        let sum_asig_pagos: Decimal = sqlx::query(&format!(
            "SELECT COALESCE(SUM(ACUM_PAGO), 0.00) FROM `{reports_db}`.`asignaciones` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones sum pagos"),
            source: e,
        })?
        .get(0);

        summary.pagos_acumulado_total = sum_hist;
        summary.pagos_conciliados = sum_hist == sum_asig_pagos;
        if !summary.pagos_conciliados {
            return Err(ReportError::ExecutionFailed(format!(
                "Descuadre de conciliación de pagos en periodo {}: historicos={} vs asignaciones={}",
                periodo, sum_hist, sum_asig_pagos
            ))
            .into());
        }

        // 9. Cálculo y distribución proporcional exacta de METAS + clasificaciones (SEGMENTO/SUBSEGMENTO NULL, SITUACION/MC)
        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_metas` WHERE periodo = ?"
        ))
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_metas delete"),
            source: e,
        })?;

        let mut obj_by_exact: HashMap<(CanalObjetivo, String, String), MetaObjectiveSpec> =
            HashMap::new();
        let mut advisors_with_cosecha_obj: HashSet<String> = HashSet::new();
        for o in &objectives {
            let g_norm = normalize_label(&o.gestor);
            let c_norm = o
                .cosecha
                .as_deref()
                .map(normalize_label)
                .unwrap_or_default();
            if o.canal == CanalObjetivo::Asesor && !c_norm.is_empty() {
                advisors_with_cosecha_obj.insert(g_norm.clone());
            }
            obj_by_exact.insert((o.canal, g_norm, c_norm), o.clone());
        }

        let default_advisor_meta: Decimal = DEFAULT_INTERNAL_ADVISOR_META.parse().unwrap();

        // Agrupar filas elegibles vs meta cero
        // Clave de grupo: (CanalObjetivo, gestor_norm, cosecha_norm)
        let mut groups: BTreeMap<(CanalObjetivo, String, String), Vec<(u64, Decimal)>> =
            BTreeMap::new();
        let mut zero_meta_rows: Vec<(u64, CanalObjetivo, String, String, Decimal, &'static str)> =
            Vec::new();
        let mut row_meta_final: HashMap<u64, Decimal> = HashMap::with_capacity(rows.len());

        for r in &rows {
            let g_norm = normalize_label(&r.gestor_vigente);
            let c_norm = normalize_label(&r.cosecha);
            if is_zero_meta_gestor(&r.gestor_vigente) {
                zero_meta_rows.push((
                    r.id,
                    r.canal,
                    r.gestor_vigente.clone(),
                    r.cosecha.clone(),
                    r.capital,
                    "GESTOR_META_CERO",
                ));
                row_meta_final.insert(r.id, Decimal::new(0, 2));
                continue;
            }
            let group_cosecha = match r.canal {
                CanalObjetivo::Empresa => c_norm,
                CanalObjetivo::Asesor => {
                    if advisors_with_cosecha_obj.contains(&g_norm) {
                        c_norm
                    } else {
                        String::new()
                    }
                }
            };
            groups
                .entry((r.canal, g_norm, group_cosecha))
                .or_default()
                .push((r.id, r.capital));
        }

        summary.registros_meta_cero = zero_meta_rows.len() as u64;

        let insert_meta_sql = format!(
            "INSERT INTO `{reports_db}`.`asignaciones_metas` \
             (periodo, reporte_id, canal, gestor, cosecha, capital_cliente, capital_total_grupo, meta_grupo, meta_asignada, es_meta_cero, motivo_meta_cero) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        );

        for (id, canal, gestor, cosecha, capital, motivo) in zero_meta_rows {
            sqlx::query(&insert_meta_sql)
                .bind(periodo)
                .bind(id)
                .bind(canal.as_str())
                .bind(&gestor)
                .bind(&cosecha)
                .bind(capital)
                .bind(Decimal::new(0, 2))
                .bind(Decimal::new(0, 2))
                .bind(Decimal::new(0, 2))
                .bind(1i8)
                .bind(motivo)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_metas zero insert"),
                    source: e,
                })?;
        }

        for ((canal, g_norm, c_norm), clients) in groups {
            let total_capital: Decimal = clients.iter().map(|(_, cap)| *cap).sum();
            let meta_opt = match obj_by_exact.get(&(canal, g_norm.clone(), c_norm.clone())) {
                Some(spec) => Some(spec.meta_objetivo),
                None if canal == CanalObjetivo::Asesor && c_norm.is_empty() => {
                    Some(default_advisor_meta)
                }
                None => None,
            };

            let Some(meta_grupo) = meta_opt else {
                summary.diagnostics.push(MetaValidationDiagnostic {
                    severity: "WARN".into(),
                    code: "META_PENDING_CONFIGURATION".into(),
                    group_key: format!("{}|{}|{}|{}", periodo, canal.as_str(), g_norm, c_norm),
                    detail: "Grupo operativo sin objetivo configurado (pendiente de configuración comercial)".into(),
                });
                for (id, cap) in clients {
                    row_meta_final.insert(id, Decimal::new(0, 2));
                    sqlx::query(&insert_meta_sql)
                        .bind(periodo)
                        .bind(id)
                        .bind(canal.as_str())
                        .bind(&g_norm)
                        .bind(&c_norm)
                        .bind(cap)
                        .bind(total_capital)
                        .bind(Decimal::new(0, 2))
                        .bind(Decimal::new(0, 2))
                        .bind(1i8)
                        .bind("PENDIENTE_CONFIGURACION")
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!("{reports_db}.asignaciones_metas pending insert"),
                            source: e,
                        })?;
                }
                continue;
            };

            if total_capital <= Decimal::ZERO && meta_grupo > Decimal::ZERO {
                summary.diagnostics.push(MetaValidationDiagnostic {
                    severity: "WARN".into(),
                    code: "GROUP_ZERO_CAPITAL".into(),
                    group_key: format!("{}|{}|{}|{}", periodo, canal.as_str(), g_norm, c_norm),
                    detail: format!(
                        "Grupo con meta {} pero capital total <= 0; se asigna 0.00 sin prorrateo",
                        meta_grupo
                    ),
                });
                for (id, cap) in clients {
                    row_meta_final.insert(id, Decimal::new(0, 2));
                    sqlx::query(&insert_meta_sql)
                        .bind(periodo)
                        .bind(id)
                        .bind(canal.as_str())
                        .bind(&g_norm)
                        .bind(&c_norm)
                        .bind(cap)
                        .bind(total_capital)
                        .bind(meta_grupo)
                        .bind(Decimal::new(0, 2))
                        .bind(1i8)
                        .bind("GRUPO_SIN_CAPITAL")
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!("{reports_db}.asignaciones_metas zero_cap insert"),
                            source: e,
                        })?;
                }
                continue;
            }

            let distributed = distribute_group_meta(meta_grupo, &clients)?;
            let sum_group: Decimal = distributed.iter().map(|(_, m)| *m).sum();
            summary.suma_objetivos_grupos += meta_grupo.round_dp(2);
            summary.suma_metas_asignadas += sum_group;
            summary.registros_meta_distribuida += distributed.len() as u64;

            let cap_lookup: HashMap<u64, Decimal> = clients.into_iter().collect();
            for (id, meta_cliente) in distributed {
                row_meta_final.insert(id, meta_cliente);
                let cap = cap_lookup.get(&id).copied().unwrap_or_default();
                sqlx::query(&insert_meta_sql)
                    .bind(periodo)
                    .bind(id)
                    .bind(canal.as_str())
                    .bind(&g_norm)
                    .bind(&c_norm)
                    .bind(cap)
                    .bind(total_capital)
                    .bind(meta_grupo)
                    .bind(meta_cliente)
                    .bind(0i8)
                    .bind(Option::<String>::None)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones_metas distributed insert"),
                        source: e,
                    })?;
            }
        }

        // 10. Persistir `META`, `SEGMENTO = NULL`, `SUBSEGMENTO = NULL`, `SITUACION` (conservada) y `MC` (catálogo)
        let update_row_sql = format!(
            "UPDATE `{reports_db}`.`asignaciones` \
             SET META = ?, SEGMENTO = NULL, SUBSEGMENTO = NULL, MC = ? \
             WHERE ID = ? AND PERIODO = ?"
        );
        for r in &rows {
            let meta_val = row_meta_final
                .get(&r.id)
                .copied()
                .unwrap_or_else(|| Decimal::new(0, 2));
            let mc_val = match r
                .situacion
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(sit) => mc_catalog.get(&normalize_label(sit)).cloned(),
                None => {
                    summary.registros_situacion_pendiente += 1;
                    None
                }
            };
            sqlx::query(&update_row_sql)
                .bind(meta_val)
                .bind(&mc_val)
                .bind(r.id)
                .bind(periodo)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones update meta/mc"),
                    source: e,
                })?;
        }

        if is_dry_run {
            tx.rollback()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{reports_db} asignaciones_v2 dry_run rollback"),
                    source: e,
                })?;
        } else {
            tx.commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{reports_db} asignaciones_v2 commit"),
                    source: e,
                })?;
        }

        Ok(summary)
    }
}
