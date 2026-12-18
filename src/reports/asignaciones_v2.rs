use crate::error::{DatabaseError, ReportError, Result};
use crate::reports::PeriodManager;
use chrono::{Datelike, NaiveDate};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, Row};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

pub const ASIGNACIONES_COOPERATIVE_LOCK: &str = "kp_reportes_asignaciones_carga";
pub const PAYMENT_HISTORY_START_YEAR: u32 = 2019;

const MONTH_ABBR_ES: [&str; 12] = [
    "ENE", "FEB", "MAR", "ABR", "MAY", "JUN", "JUL", "AGO", "SET", "OCT", "NOV", "DIC",
];

const MONTH_FULL_ES: [&str; 12] = [
    "ENERO",
    "FEBRERO",
    "MARZO",
    "ABRIL",
    "MAYO",
    "JUNIO",
    "JULIO",
    "AGOSTO",
    "SETIEMBRE",
    "OCTUBRE",
    "NOVIEMBRE",
    "DICIEMBRE",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TCanal {
    KpInvest,
    Out,
    Judicial,
}

impl TCanal {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::KpInvest => "KP INVEST",
            Self::Out => "OUT",
            Self::Judicial => "JUDICIAL",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match normalize_label(raw).as_str() {
            "KP INVEST" | "KPINVEST" => Some(Self::KpInvest),
            "OUT" | "OUTSOURCING" => Some(Self::Out),
            "JUDICIAL" => Some(Self::Judicial),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AlcanceMeta {
    PorAsesor,
    PorEmpresaCosecha,
    TodoCanal,
}

impl AlcanceMeta {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PorAsesor => "POR_ASESOR",
            Self::PorEmpresaCosecha => "POR_EMPRESA_COSECHA",
            Self::TodoCanal => "TODO_CANAL",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match normalize_label(raw).as_str() {
            "POR_ASESOR" | "POR ASESOR" => Some(Self::PorAsesor),
            "POR_EMPRESA_COSECHA" | "POR EMPRESA COSECHA" => Some(Self::PorEmpresaCosecha),
            "TODO_CANAL" | "TODO CANAL" => Some(Self::TodoCanal),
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
pub struct MetaRuleSpec {
    pub periodo: u32,
    pub t_canal: TCanal,
    pub cosecha: Option<String>,
    pub alcance: AlcanceMeta,
    pub meta: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaValidationDiagnostic {
    pub severity: String,
    pub code: String,
    pub group_key: String,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaymentColumnKind {
    /// Año completo anterior al año de inicio de la ventana móvil (p. ej. `ACUM_2019`..`ACUM_2025`)
    FullYear(u32),
    /// Acumulado parcial del año donde inicia la ventana móvil (p. ej. `ACUM_ENE_MAY26`: `start_yyyymm..=end_yyyymm`)
    PartialYear {
        year: u32,
        start_yyyymm: u32,
        end_yyyymm: u32,
    },
    /// Uno de los 6 meses completos inmediatamente anteriores al periodo (p. ej. `PAG_JUN26`)
    SingleMonth(u32),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentColumnSpec {
    pub header: String,
    pub kind: PaymentColumnKind,
}

impl PaymentColumnSpec {
    pub fn matches_period(&self, periodo_pago: u32) -> bool {
        match self.kind {
            PaymentColumnKind::FullYear(y) => periodo_pago / 100 == y,
            PaymentColumnKind::PartialYear {
                start_yyyymm,
                end_yyyymm,
                ..
            } => periodo_pago >= start_yyyymm && periodo_pago <= end_yyyymm,
            PaymentColumnKind::SingleMonth(p) => periodo_pago == p,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PaymentLinkageStats {
    pub vinculados: u64,
    pub ambiguos: u64,
    pub sin_correspondencia: u64,
    pub cartera_excluida: u64,
    pub monto_vinculado: Decimal,
    pub monto_ambiguo: Decimal,
    pub monto_sin_correspondencia: Decimal,
    pub monto_cartera_excluida: Decimal,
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
    pub payment_stats: PaymentLinkageStats,
    pub registros_meta_cero: u64,
    pub registros_meta_distribuida: u64,
    pub suma_metas_asignadas: Decimal,
    pub suma_objetivos_grupos: Decimal,
    pub tipificaciones_desconocidas: u64,
    pub diagnostics: Vec<MetaValidationDiagnostic>,
    pub elapsed_ms: u128,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IncrementalMetaGroup {
    pub t_canal: TCanal,
    pub nuevo_gestor: String,
    pub cosecha: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoricalPqBackfillSummary {
    pub periodo: u32,
    pub dry_run: bool,
    pub registros: u64,
    pub pagos_desde_historicos: u64,
    pub pagos_desde_fotografia_fisica: u64,
    pub suma_visibles: Decimal,
    pub suma_acum_pago_historico: Decimal,
    pub conciliado: bool,
}

/// Jerarquía productiva de tipificaciones de gestión (menor puntuación = mejor gestión).
/// Respeta la precedencia comercial `CD+` > `CD-` > `CI` > `NC` > `SG`.
pub fn tipificacion_priority_rank(tip: &str) -> u16 {
    let norm = normalize_tipificacion(tip);
    match norm.as_str() {
        "YA_PAGO" => 10,
        "SEGUIMIENTO_CONVENIO_VIGENTE" => 15,
        "ABONOS_LIBRES" => 20,
        "CLIENTE_PAGO_PARCIALMENTE_DEUDA" => 25,
        "PROPUESTA_DE_PAGO" => 30,
        "NEGOCIACION" => 35,
        "RECORDATORIO_DE_PROMESAS" => 40,
        "CITA_TELEFONICA" => 45,
        "CITA" => 46,
        "RECIBIDO_POR_TITULAR" => 50,
        "DIFICULTAD_DE_PAGO" => 60,
        "CLIENTE_INSOLVENTE" => 62,
        "CLIENTE_LOCALIZADO_SIN_INTERES" => 64,
        "CLIENTE_RENUENTE" => 66,
        "DESACUERDO" => 68,
        "CLIENTE_CORTA_LA_LLAMADA" => 69,
        "MENSAJE_CON_CONYUGE" => 70,
        "MENSAJE_CON_FAMILIAR" => 72,
        "RECIBIDO_POR_FAMILIAR" => 74,
        "MENSAJE_CON_TERCERO" => 76,
        "FALLECIDO" => 78,
        "TELEFONO_EQUIVOCADO" => 79,
        "BAJO_PUERTA" => 80,
        "CLIENTE_SE_MUDO" => 81,
        "NO_VIVE_EN_DIRECCION" => 82,
        "CORTAN_LLAMADA" => 83,
        "CASILLA_DE_VOZ" => 84,
        "DIRECCION_INCOMPLETA" => 85,
        "NO_CONTESTA" => 86,
        "ZONA_PELIGROSA" => 87,
        "FS_NO_EXISTE" => 88,
        "DIRECCION_NO_EXISTE" => 89,
        "" | "SIN_GESTION" => 999,
        _ => 500,
    }
}

/// Parsea el nombre de una columna física histórica de pagos en `asignaciones`
/// (p. ej. `ACUM_2019` -> `201912`, `PAG_ENE26` -> `202601`, `PAG_SET26` -> `202609`).
pub fn parse_physical_payment_column(col: &str) -> Option<u32> {
    let up = col.trim().to_ascii_uppercase();
    if let Some(rest) = up.strip_prefix("ACUM_") {
        if rest.len() == 4 && rest.chars().all(|c| c.is_ascii_digit()) {
            let y: u32 = rest.parse().ok()?;
            if (2019..=2099).contains(&y) {
                return Some(y * 100 + 12);
            }
        }
        return None;
    }
    if let Some(rest) = up.strip_prefix("PAG_") {
        if rest.len() == 5 {
            let abbr = &rest[..3];
            let yy_str = &rest[3..5];
            let yy: u32 = yy_str.parse().ok()?;
            let month = MONTH_ABBR_ES
                .iter()
                .position(|m| *m == abbr)
                .map(|idx| (idx + 1) as u32)?;
            return Some((2000 + yy) * 100 + month);
        }
    }
    None
}

/// Normaliza cadenas de gestores y tipificaciones (mayúsculas, sin tildes, espacios colapsados).
pub fn normalize_label(raw: &str) -> String {
    raw.trim()
        .to_uppercase()
        .replace('Á', "A")
        .replace('É', "E")
        .replace('Í', "I")
        .replace('Ó', "O")
        .replace(['Ú', 'Ü'], "U")
        .replace('Ñ', "N")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Normaliza tipificaciones comerciales preservando guiones bajos equivalentes a espacios.
pub fn normalize_tipificacion(raw: &str) -> String {
    normalize_label(raw).replace(' ', "_")
}

/// Determina si un gestor debe recibir obligatoriamente `META = 0.00` (nunca `NULL`),
/// independientemente de su canal.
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

/// Clasifica un gestor en `(CANAL, T_CANAL)` respetando la taxonomía productiva oficial
/// cuando no existe entrada explícita en `asignaciones_catalogo_canales` ni en
/// `asignaciones_asesores_elegibles`:
/// - `JUDICIAL` (`Alfredo Takach`, `Susana Alvarado`, o etiqueta JUDICIAL): `("INTERNO", TCanal::Judicial)`
/// - `OUT` (`ESCALL`, `BKC`, `JyC`, `Financobro`, `Gisella Gaona`): `("EXTERNO", TCanal::Out)`
/// - Resto de asesores internos y `BOLSA`: `("INTERNO", TCanal::KpInvest)`
pub fn classify_canal_and_t_canal(gestor: &str) -> (&'static str, TCanal) {
    let norm = normalize_label(gestor);
    if matches!(norm.as_str(), "ALFREDO TAKACH" | "SUSANA ALVARADO") || norm.contains("JUDICIAL") {
        return ("INTERNO", TCanal::Judicial);
    }
    if matches!(
        norm.as_str(),
        "ESCALL" | "BKC" | "JYC" | "FINANCOBRO" | "GISELLA GAONA"
    ) {
        return ("EXTERNO", TCanal::Out);
    }
    ("INTERNO", TCanal::KpInvest)
}

/// Resuelve `(CANAL, T_CANAL)` consultando primero el catálogo mantenible cargado desde BD
/// (`asignaciones_catalogo_canales` + `asignaciones_asesores_elegibles`) y aplicando
/// `classify_canal_and_t_canal` como respaldo determinístico.
pub fn resolve_canal_and_t_canal(
    gestor: &str,
    catalog: &HashMap<String, (&'static str, TCanal)>,
) -> (&'static str, TCanal) {
    let norm = normalize_label(gestor);
    if let Some(&mapped) = catalog.get(&norm) {
        return mapped;
    }
    classify_canal_and_t_canal(gestor)
}

/// Carga el catálogo mantenible de canales por gestor desde `asignaciones_catalogo_canales`
/// (prioridad 1) y `asignaciones_asesores_elegibles` del periodo (prioridad 2).
/// Es seguro incluso si alguna de las tablas aún no existe en el esquema objetivo.
pub async fn load_canal_catalog(
    pool: &MySqlPool,
    reports_db: &str,
    periodo: u32,
) -> Result<HashMap<String, (&'static str, TCanal)>> {
    let mut map: HashMap<String, (&'static str, TCanal)> = HashMap::new();

    let has_catalog: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones_catalogo_canales'",
    )
    .bind(reports_db)
    .fetch_one(pool)
    .await
    .unwrap_or(0);

    if has_catalog > 0 {
        let rows = sqlx::query(&format!(
            "SELECT GESTOR, CAST(CANAL AS CHAR) AS CANAL, CAST(T_CANAL AS CHAR) AS T_CANAL \
             FROM `{reports_db}`.`asignaciones_catalogo_canales` \
             WHERE ACTIVO = 1"
        ))
        .fetch_all(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_catalogo_canales"),
            source: e,
        })?;

        for r in rows {
            let gestor: String = r.get("GESTOR");
            let canal_raw: String = r.get("CANAL");
            let t_canal_raw: String = r.get("T_CANAL");
            if let Some(t_canal) = TCanal::parse(&t_canal_raw) {
                let canal: &'static str = if canal_raw.trim().eq_ignore_ascii_case("EXTERNO") {
                    "EXTERNO"
                } else {
                    "INTERNO"
                };
                map.insert(normalize_label(&gestor), (canal, t_canal));
            }
        }
    }

    let has_eligibles: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones_asesores_elegibles'",
    )
    .bind(reports_db)
    .fetch_one(pool)
    .await
    .unwrap_or(0);

    if has_eligibles > 0 {
        let rows = sqlx::query(&format!(
            "SELECT GESTOR, CAST(T_CANAL AS CHAR) AS T_CANAL \
             FROM `{reports_db}`.`asignaciones_asesores_elegibles` \
             WHERE PERIODO = ? AND ACTIVO = 1"
        ))
        .bind(periodo)
        .fetch_all(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_asesores_elegibles canal lookup"),
            source: e,
        })?;

        for r in rows {
            let gestor: String = r.get("GESTOR");
            let t_canal_raw: String = r.get("T_CANAL");
            if let Some(t_canal) = TCanal::parse(&t_canal_raw) {
                let canal: &'static str = if t_canal == TCanal::Out {
                    "EXTERNO"
                } else {
                    "INTERNO"
                };
                map.entry(normalize_label(&gestor))
                    .or_insert((canal, t_canal));
            }
        }
    }

    Ok(map)
}

/// Normaliza un departamento peruano (mayúsculas sin tildes, alias y typos frecuentes)
/// y retorna `(DEPARTAMENTO_OFICIAL, ZONA_OFICIAL)` según el catálogo oficial de los 25
/// departamentos del Perú (`AYACUCHO -> CENTRO`, `CALLAO -> CENTRO`).
/// Retorna `None` para basura no recuperable (`'NULL'`, `'NO TENGO'`, direcciones, números)
/// o valores extranjeros fuera del catálogo de Perú.
pub fn canonical_peru_departamento_and_zona(raw: &str) -> Option<(&'static str, &'static str)> {
    let norm = normalize_label(raw);
    if norm.is_empty() || matches!(norm.as_str(), "NULL" | "N/A" | "NA" | "NONE" | "SIN DATO") {
        return None;
    }
    let canonical = match norm.as_str() {
        // NORTE (6)
        "ANCASH" | "AANCASH" | "ANCAHS" | "ANCAS" => "ANCASH",
        "CAJAMARCA" | "CAJAMARC" => "CAJAMARCA",
        "LA LIBERTAD" | "LA LIBERTDA" | "LALIBERTAD" => "LA LIBERTAD",
        "LAMBAYEQUE" | "LAMBAYEQU" | "LAMBAQUE" => "LAMBAYEQUE",
        "PIURA" => "PIURA",
        "TUMBES" => "TUMBES",
        // CENTRO (7)
        "AYACUCHO" | "AYACUCH" | "AYACUHO" => "AYACUCHO",
        "CALLAO"
        | "PROVINCIA CONSTITUCIONAL DEL CALLAO"
        | "PROV. CONST. DEL CALLAO"
        | "PROV CONST DEL CALLAO"
        | "PROV. CONSTITUCIONAL DEL CALLAO"
        | "EL CALLAO" => "CALLAO",
        "HUANCAVELICA" | "HUANCAVELIC" | "HUANVELICA" => "HUANCAVELICA",
        "HUANUCO" => "HUANUCO",
        "JUNIN" => "JUNIN",
        "LIMA" | "LIMA-CALLAO" | "LIMA - CALLAO" | "LIMA / CALLAO" | "LIMA METROPOLITANA"
        | "LIMA PROVINCIA" | "LIMA PROVINCIAS" | "REGION LIMA" => "LIMA",
        "PASCO" => "PASCO",
        // SUR (7)
        "APURIMAC" | "APURIMA" => "APURIMAC",
        "AREQUIPA" | "AREQUIP" | "AREQUIAP" => "AREQUIPA",
        "CUSCO" | "CUZCO" => "CUSCO",
        "ICA" => "ICA",
        "MOQUEGUA" | "MOQUEGU" => "MOQUEGUA",
        "PUNO" => "PUNO",
        "TACNA" => "TACNA",
        // ESTE (5)
        "AMAZONAS" | "AMAZONA" => "AMAZONAS",
        "LORETO" => "LORETO",
        "MADRE DE DIOS" | "MADRE DE DIO" | "MADREDEDIOS" => "MADRE DE DIOS",
        "SAN MARTIN" | "SAN MARTI" | "SANMARTIN" | "SAN MARTN" => "SAN MARTIN",
        "UCAYALI" | "UCAYAL" => "UCAYALI",
        _ => return None,
    };

    let zona = match canonical {
        "ANCASH" | "CAJAMARCA" | "LA LIBERTAD" | "LAMBAYEQUE" | "PIURA" | "TUMBES" => "NORTE",
        "AYACUCHO" | "CALLAO" | "HUANCAVELICA" | "HUANUCO" | "JUNIN" | "LIMA" | "PASCO" => "CENTRO",
        "APURIMAC" | "AREQUIPA" | "CUSCO" | "ICA" | "MOQUEGUA" | "PUNO" | "TACNA" => "SUR",
        "AMAZONAS" | "LORETO" | "MADRE DE DIOS" | "SAN MARTIN" | "UCAYALI" => "ESTE",
        _ => return None,
    };

    Some((canonical, zona))
}

/// Resuelve `(DEPARTAMENTO, ZONA)` aplicando estrictamente la prioridad de fuentes:
/// - Prioridad 1: `kp_gold.search_direcciones` (incluyendo regla `provincia == 'CALLAO'` cuando `departamento` está vacío/NULL).
/// - Prioridad 2: `kp_crm_replica.clientes_cuentas.dpto`.
/// - Prioridad 3: valor actual en `kp_reportes.asignaciones.DEPARTAMENTO`.
/// - Si ninguna fuente mapea a uno de los 25 departamentos oficiales de Perú, retorna `None` (`DEPARTAMENTO = NULL, ZONA = NULL`).
pub fn resolve_departamento_and_zona_with_priority(
    search_dir_dpto: Option<&str>,
    search_dir_prov: Option<&str>,
    crm_dpto: Option<&str>,
    current_dpto: Option<&str>,
) -> Option<(&'static str, &'static str)> {
    // Prioridad 1: search_direcciones (con regla obligatoria de CALLAO por provincia)
    let p1_raw = search_dir_dpto
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            search_dir_prov
                .filter(|p| normalize_label(p) == "CALLAO")
                .map(|_| "CALLAO")
        });
    if let Some(v) = p1_raw {
        if let Some(res) = canonical_peru_departamento_and_zona(v) {
            return Some(res);
        }
    }

    // Prioridad 2: clientes_cuentas.dpto
    if let Some(v) = crm_dpto {
        if let Some(res) = canonical_peru_departamento_and_zona(v) {
            return Some(res);
        }
    }

    // Prioridad 3: valor actual en asignaciones.DEPARTAMENTO
    if let Some(v) = current_dpto {
        if let Some(res) = canonical_peru_departamento_and_zona(v) {
            return Some(res);
        }
    }

    None
}

/// Evalúa la clasificación comercial efectiva de `SITUACION` y `MC` siguiendo el orden de prioridad
/// aprobado para la fotografía de apertura de `periodo`:
/// 1. Comportamiento de pagos históricos (`< periodo`):
///    - Si pagó en el mes inmediato anterior (`prev_1`): `VIENEN PAGANDO` (`CD+`).
///    - Si su último pago fue anterior a `prev_1`: `DEJARON DE PAGAR EN <ESTADO_PAGO>` (`CD+`).
/// 2. Promesas aprobadas incumplidas (`< periodo`, nunca futuras) cuando no existen pagos aplicables:
///    - `INCUMPLIDO <MES><YY>` (`CD+`).
/// 3. Mejor reacción histórica (`MEJOR_REACCION`) distinta de `SIN GESTION`.
/// 4. Situación existente no vacía (para preservar clasificaciones ya validadas).
/// 5. Fallback final: `SIN GESTION` y `MC = SG`.
pub fn classify_effective_situacion(
    periodo: u32,
    max_periodo_pago: Option<u32>,
    max_breached_promise_period: Option<u32>,
    mejor_reaccion: Option<&str>,
    existing_situacion: Option<&str>,
    catalog_fallback: &HashMap<String, CategoriaMc>,
) -> Result<(String, Option<CategoriaMc>, bool)> {
    // 1. Pagos históricos (< periodo)
    if let Some(mp) = max_periodo_pago {
        if mp < periodo {
            let prev_1 = previous_n_periods(periodo, 1)?[0];
            let sit = if mp >= prev_1 {
                "VIENEN PAGANDO".to_string()
            } else {
                let estado_pago = format_estado_pago(periodo, Some(mp))?;
                format!("DEJARON DE PAGAR EN {estado_pago}")
            };
            return Ok(resolve_situacion_and_mc(Some(&sit), catalog_fallback));
        }
    }

    // 2. Promesas aprobadas incumplidas (< periodo; nunca futuras)
    if let Some(bp) = max_breached_promise_period {
        if bp < periodo {
            let abbr = format_month_abbr(bp)?;
            let sit = format!("INCUMPLIDO {abbr}");
            return Ok(resolve_situacion_and_mc(Some(&sit), catalog_fallback));
        }
    }

    // 3. Mejor reacción histórica distinta de SIN GESTION
    if let Some(mr) = mejor_reaccion
        .map(str::trim)
        .filter(|s| !s.is_empty() && normalize_label(s) != "SIN GESTION")
    {
        return Ok(resolve_situacion_and_mc(Some(mr), catalog_fallback));
    }

    // 4. Situación existente no vacía
    if let Some(ex) = existing_situacion.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(resolve_situacion_and_mc(Some(ex), catalog_fallback));
    }

    // 5. Fallback comercial obligatorio
    Ok(("SIN GESTION".to_string(), Some(CategoriaMc::Sg), false))
}

/// Devuelve los `count` periodos `YYYYMM` estrictamente anteriores a `periodo`, en orden ascendente.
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

/// Devuelve la abreviatura comercial de mes (`ENE26`, `SET26`, `DIC26`, `ENE27`).
pub fn format_month_abbr(periodo: u32) -> Result<String> {
    if !PeriodManager::is_valid_yyyymm(periodo) {
        return Err(ReportError::InvalidPeriod(periodo).into());
    }
    let yy = (periodo / 100) % 100;
    let m = (periodo % 100) as usize;
    Ok(format!("{}{:02}", MONTH_ABBR_ES[m - 1], yy))
}

/// Devuelve el encabezado dinámico de mejor gestión del mes anterior (p. ej. `MEJOR GESTION NOVIEMBRE`).
pub fn mejor_gestion_header(periodo: u32) -> Result<String> {
    let prev = previous_n_periods(periodo, 1)?[0];
    let m = (prev % 100) as usize;
    Ok(format!("MEJOR GESTION {}", MONTH_FULL_ES[m - 1]))
}

/// Construye los 51 encabezados comerciales oficiales de Power Query para `periodo`
/// (35 columnas base + columnas dinámicas de pagos + `ACUM_PAGO` + `ESTADO_PAGO`, sin `ID` ni `PERIODO`).
pub fn build_powerquery_commercial_headers(
    periodo: u32,
) -> Result<(Vec<String>, Vec<PaymentColumnSpec>)> {
    let mejor_mes = mejor_gestion_header(periodo)?;
    let pay_cols = build_payment_columns_layout(periodo)?;
    let mut headers = vec![
        "CADENA".to_string(),
        "FECHA_COMPRA".to_string(),
        "NRO_DOC_TIT".to_string(),
        "TITULAR".to_string(),
        "SIG_CLIT.".to_string(),
        "CANT._CTAS.".to_string(),
        "TIPO_MONTO".to_string(),
        "AÑO_CAST.".to_string(),
        "DPTO.".to_string(),
        "ZONA".to_string(),
        "R_KAPITAL".to_string(),
        "EDAD".to_string(),
        "SEXO".to_string(),
        "ESTADO CIVIL".to_string(),
        "SEGMENTO".to_string(),
        "SUBSEGMENTO".to_string(),
        "MC".to_string(),
        "SITUACION".to_string(),
        "MEJOR REACCION".to_string(),
        "ULTIMA GESTION".to_string(),
        mejor_mes,
        "CEL1".to_string(),
        "CEL2".to_string(),
        "CEL3".to_string(),
        "ORIGEN".to_string(),
        "ENTIDAD".to_string(),
        "COSECHA".to_string(),
        "CANAL".to_string(),
        "T_CANAL".to_string(),
        "GESTOR_ASIGNADO".to_string(),
        "NUEVO_GESTOR".to_string(),
        "META".to_string(),
        "CAPITAL".to_string(),
        "INTERES".to_string(),
        "DEUDA_TOTAL".to_string(),
    ];
    for pc in &pay_cols {
        headers.push(pc.header.clone());
    }
    headers.push("ACUM_PAGO".to_string());
    headers.push("ESTADO_PAGO".to_string());
    Ok((headers, pay_cols))
}

/// Construye las columnas dinámicas de pagos mutuamente excluyentes según la regla comercial (Sección 8):
/// 1. Acumulados anuales desde 2019 anteriores al año de inicio de la ventana móvil.
/// 2. Acumulado parcial del año que contiene el inicio de la ventana (cuando no empieza en enero).
/// 3. Últimos 6 meses completos anteriores al periodo solicitado (`PAG_<MES><YY>`).
pub fn build_payment_columns_layout(periodo: u32) -> Result<Vec<PaymentColumnSpec>> {
    let rolling_6 = previous_n_periods(periodo, 6)?;
    let rolling_start = rolling_6[0];
    let rolling_start_year = rolling_start / 100;
    let rolling_start_month = rolling_start % 100;

    let mut cols = Vec::new();
    for year in PAYMENT_HISTORY_START_YEAR..rolling_start_year {
        cols.push(PaymentColumnSpec {
            header: format!("ACUM_{}", year),
            kind: PaymentColumnKind::FullYear(year),
        });
    }

    if rolling_start_month > 1 {
        let partial_end_month = rolling_start_month - 1;
        let yy = rolling_start_year % 100;
        let header = if partial_end_month == 1 {
            format!("ACUM_ENE{:02}", yy)
        } else {
            format!(
                "ACUM_ENE_{}{:02}",
                MONTH_ABBR_ES[(partial_end_month - 1) as usize],
                yy
            )
        };
        cols.push(PaymentColumnSpec {
            header,
            kind: PaymentColumnKind::PartialYear {
                year: rolling_start_year,
                start_yyyymm: rolling_start_year * 100 + 1,
                end_yyyymm: rolling_start_year * 100 + partial_end_month,
            },
        });
    }

    for m_per in rolling_6 {
        cols.push(PaymentColumnSpec {
            header: format!("PAG_{}", format_month_abbr(m_per)?),
            kind: PaymentColumnKind::SingleMonth(m_per),
        });
    }

    Ok(cols)
}

/// Formatea `ESTADO_PAGO` según nomenclatura comercial aprobada (Sección 9):
/// - `SINPAGOS` si no existen pagos aplicables en el corte.
/// - Año completo (`2019`, `2020`, ..., `2025`) si el último pago pertenece a un año histórico completo.
/// - Abreviatura mensual (`ENE26`, `FEB26`, ..., `NOV26`) si pertenece al año de la ventana móvil
///   (incluyendo pagos dentro del acumulado parcial `ACUM_ENE_MAY26`, conservando su mes real).
pub fn format_estado_pago(
    periodo_asignacion: u32,
    max_periodo_pago: Option<u32>,
) -> Result<String> {
    let Some(last_p) = max_periodo_pago else {
        return Ok("SINPAGOS".to_string());
    };
    if !PeriodManager::is_valid_yyyymm(last_p) {
        return Err(ReportError::InvalidPeriod(last_p).into());
    }
    let rolling_start = previous_n_periods(periodo_asignacion, 6)?[0];
    let rolling_start_year = rolling_start / 100;
    let last_year = last_p / 100;
    if last_year < rolling_start_year {
        Ok(last_year.to_string())
    } else {
        format_month_abbr(last_p)
    }
}

/// Resuelve `SITUACION` final y `MC` según la matriz comercial aprobada (Secciones 10 y 11).
/// Devuelve `(situacion_final, mc_opt, es_desconocida)`.
/// - Vacío / NULL / espacios -> `("SIN GESTION", Some(CategoriaMc::Sg), false)`.
/// - Distingue estrictamente `CLIENTE_CORTA_LA_LLAMADA` (`CD-`) de `CORTAN_LLAMADA` (`NC`).
pub fn resolve_situacion_and_mc(
    raw_situacion: Option<&str>,
    catalog_fallback: &HashMap<String, CategoriaMc>,
) -> (String, Option<CategoriaMc>, bool) {
    let trimmed = raw_situacion.map(str::trim).unwrap_or("");
    if trimmed.is_empty() {
        return ("SIN GESTION".to_string(), Some(CategoriaMc::Sg), false);
    }

    let norm_space = normalize_label(trimmed);
    let norm_key = normalize_tipificacion(trimmed);

    if norm_space == "SIN GESTION" || norm_key == "SIN_GESTION" {
        return ("SIN GESTION".to_string(), Some(CategoriaMc::Sg), false);
    }

    // Reglas dinámicas CD+ (Sección 11)
    if norm_space == "VIENEN PAGANDO"
        || norm_space.starts_with("DEJARON DE PAGAR")
        || norm_space.starts_with("INCUMPLIDO")
    {
        return (trimmed.to_string(), Some(CategoriaMc::CdPlus), false);
    }

    let mc_static = match norm_key.as_str() {
        // CD+
        "YA_PAGO"
        | "ABONOS_LIBRES"
        | "CLIENTE_PAGO_PARCIALMENTE_DEUDA"
        | "NEGOCIACION"
        | "PROPUESTA_DE_PAGO"
        | "RECORDATORIO_DE_PROMESAS"
        | "SEGUIMIENTO_CONVENIO_VIGENTE"
        | "CITA_TELEFONICA"
        | "CITA"
        | "RECIBIDO_POR_TITULAR" => Some(CategoriaMc::CdPlus),
        // CD-
        "CLIENTE_INSOLVENTE"
        | "DIFICULTAD_DE_PAGO"
        | "CLIENTE_LOCALIZADO_SIN_INTERES"
        | "CLIENTE_RENUENTE"
        | "DESACUERDO"
        | "CLIENTE_CORTA_LA_LLAMADA" => Some(CategoriaMc::CdMinus),
        // CI
        "MENSAJE_CON_CONYUGE"
        | "MENSAJE_CON_FAMILIAR"
        | "RECIBIDO_POR_FAMILIAR"
        | "MENSAJE_CON_TERCERO"
        | "FALLECIDO"
        | "TELEFONO_EQUIVOCADO" => Some(CategoriaMc::Ci),
        // NC
        "BAJO_PUERTA"
        | "CLIENTE_SE_MUDO"
        | "NO_VIVE_EN_DIRECCION"
        | "CORTAN_LLAMADA"
        | "CASILLA_DE_VOZ"
        | "DIRECCION_INCOMPLETA"
        | "NO_CONTESTA"
        | "ZONA_PELIGROSA"
        | "FS_NO_EXISTE"
        | "DIRECCION_NO_EXISTE" => Some(CategoriaMc::Nc),
        _ => None,
    };

    if let Some(mc) = mc_static {
        return (trimmed.to_string(), Some(mc), false);
    }

    if let Some(&mc) = catalog_fallback
        .get(&norm_key)
        .or_else(|| catalog_fallback.get(&norm_space))
    {
        return (trimmed.to_string(), Some(mc), false);
    }

    (trimmed.to_string(), None, true)
}

/// Valida las reglas canónicas de `asignaciones_metas_reglas` (unicidad por `PERIODO + T_CANAL + COSECHA`
/// incluyendo `COSECHA = NULL`, importes no negativos y coherencia de alcance).
pub fn validate_meta_rules(rules: &[MetaRuleSpec]) -> Result<()> {
    let mut seen: HashSet<(u32, TCanal, String)> = HashSet::new();
    for r in rules {
        if r.meta < Decimal::ZERO {
            return Err(ReportError::ExecutionFailed(format!(
                "Meta negativa inválida ({}) en regla ({}, {}, {:?})",
                r.meta,
                r.periodo,
                r.t_canal.as_str(),
                r.cosecha
            ))
            .into());
        }
        let c_key = r
            .cosecha
            .as_deref()
            .map(normalize_label)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "__ALL__".to_string());
        if !seen.insert((r.periodo, r.t_canal, c_key.clone())) {
            return Err(ReportError::ExecutionFailed(format!(
                "Regla duplicada para ({}, {}, '{}')",
                r.periodo,
                r.t_canal.as_str(),
                c_key
            ))
            .into());
        }
    }
    Ok(())
}

/// Distribución proporcional exacta a céntimos con ajuste determinista por restos mayores
/// y desempate por `CAPITAL DESC, ID ASC`:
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
    for &(id, capital) in clients {
        if capital < Decimal::ZERO {
            return Err(ReportError::ExecutionFailed(format!(
                "Capital negativo ({}) detectado en registro {}",
                capital, id
            ))
            .into());
        }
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

/// Generador mensual independiente de Asignaciones V2 (RUST-PROD-03).
/// Compatible con las estructuras productivas reales de `kp_reportes` (Sección 20).
pub struct AsignacionesV2Generator;

impl AsignacionesV2Generator {
    /// Adquiere bloqueo cooperativo `kp_reportes_asignaciones_carga` y ejecuta la generación mensual.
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
            return Err(ReportError::HistoricalPeriodBlocked {
                period: periodo,
                current_period: active_period_lima,
            }
            .into());
        }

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

    /// Recálculo incremental de metas únicamente para los grupos afectados (anterior y nuevo)
    /// tras un cambio de `NUEVO_GESTOR`, sin recalcular toda la cartera cada 5 minutos (Sección 23).
    pub async fn recalculate_metas_for_groups(
        target_pool: &MySqlPool,
        reports_db: &str,
        periodo: u32,
        active_period_lima: u32,
        groups: &[IncrementalMetaGroup],
        is_dry_run: bool,
    ) -> Result<(u64, Vec<MetaValidationDiagnostic>)> {
        if !PeriodManager::is_valid_yyyymm(periodo) {
            return Err(ReportError::InvalidPeriod(periodo).into());
        }
        if PeriodManager::is_historical(periodo, active_period_lima) {
            return Err(ReportError::HistoricalPeriodBlocked {
                period: periodo,
                current_period: active_period_lima,
            }
            .into());
        }
        if groups.is_empty() {
            return Ok((0, Vec::new()));
        }

        let mut lock_conn =
            target_pool
                .acquire()
                .await
                .map_err(|e| DatabaseError::ConnectionFailed {
                    target: format!("{reports_db} (lock meta incremental)"),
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
                "Bloqueo cooperativo '{}' ocupado",
                ASIGNACIONES_COOPERATIVE_LOCK
            ))
            .into());
        }

        let res = Self::recalculate_groups_locked(
            &mut lock_conn,
            reports_db,
            periodo,
            groups,
            is_dry_run,
        )
        .await;

        let _ = sqlx::query("SELECT RELEASE_LOCK(?)")
            .bind(ASIGNACIONES_COOPERATIVE_LOCK)
            .fetch_one(&mut *lock_conn)
            .await;

        res
    }

    async fn recalculate_groups_locked(
        conn: &mut sqlx::MySqlConnection,
        reports_db: &str,
        periodo: u32,
        groups: &[IncrementalMetaGroup],
        is_dry_run: bool,
    ) -> Result<(u64, Vec<MetaValidationDiagnostic>)> {
        use sqlx::Connection;
        let rules = Self::load_meta_rules(&mut *conn, reports_db, periodo).await?;
        let eligibles = Self::load_eligible_gestores(&mut *conn, reports_db, periodo).await?;
        let mut diagnostics = Vec::new();
        let mut updated_rows: u64 = 0;

        let mut tx = conn
            .begin()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: format!("{reports_db} meta incremental tx"),
                source: e,
            })?;

        let mut dedup_groups: HashSet<(TCanal, String, String)> = HashSet::new();
        for g in groups {
            let g_norm = normalize_label(&g.nuevo_gestor);
            let c_norm = match g.t_canal {
                TCanal::Out => g
                    .cosecha
                    .as_deref()
                    .map(normalize_label)
                    .unwrap_or_default(),
                TCanal::KpInvest | TCanal::Judicial => String::new(),
            };
            dedup_groups.insert((g.t_canal, g_norm, c_norm));
        }

        for (t_canal, g_norm, c_norm) in dedup_groups {
            let rows = match t_canal {
                TCanal::Out => sqlx::query(&format!(
                    "SELECT ID, DEUDA_CAPITAL, COALESCE(COSECHA, '') AS COSECHA, \
                            COALESCE(NULLIF(TRIM(NUEVO_GESTOR), ''), GESTOR_ASIGNADO) AS GESTOR_VIGENTE \
                     FROM `{reports_db}`.`asignaciones` \
                     WHERE PERIODO = ? AND UPPER(TRIM(T_CANAL)) = 'OUT' \
                       AND UPPER(TRIM(COALESCE(NULLIF(TRIM(NUEVO_GESTOR), ''), GESTOR_ASIGNADO))) = ? \
                       AND UPPER(TRIM(COALESCE(COSECHA, ''))) = ? \
                     ORDER BY ID ASC"
                ))
                .bind(periodo)
                .bind(&g_norm)
                .bind(&c_norm)
                .fetch_all(&mut *tx)
                .await,
                TCanal::KpInvest => sqlx::query(&format!(
                    "SELECT ID, DEUDA_CAPITAL, COALESCE(COSECHA, '') AS COSECHA, \
                            COALESCE(NULLIF(TRIM(NUEVO_GESTOR), ''), GESTOR_ASIGNADO) AS GESTOR_VIGENTE \
                     FROM `{reports_db}`.`asignaciones` \
                     WHERE PERIODO = ? AND UPPER(TRIM(T_CANAL)) = 'KP INVEST' \
                       AND UPPER(TRIM(COALESCE(NULLIF(TRIM(NUEVO_GESTOR), ''), GESTOR_ASIGNADO))) = ? \
                     ORDER BY ID ASC"
                ))
                .bind(periodo)
                .bind(&g_norm)
                .fetch_all(&mut *tx)
                .await,
                TCanal::Judicial => sqlx::query(&format!(
                    "SELECT ID, DEUDA_CAPITAL, COALESCE(COSECHA, '') AS COSECHA, \
                            COALESCE(NULLIF(TRIM(NUEVO_GESTOR), ''), GESTOR_ASIGNADO) AS GESTOR_VIGENTE \
                     FROM `{reports_db}`.`asignaciones` \
                     WHERE PERIODO = ? AND UPPER(TRIM(T_CANAL)) = 'JUDICIAL' \
                       AND UPPER(TRIM(COALESCE(NULLIF(TRIM(NUEVO_GESTOR), ''), GESTOR_ASIGNADO))) = ? \
                     ORDER BY ID ASC"
                ))
                .bind(periodo)
                .bind(&g_norm)
                .fetch_all(&mut *tx)
                .await,
            }
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones incremental meta group"),
                source: e,
            })?;

            if rows.is_empty() {
                continue;
            }

            let clients: Vec<(u64, Decimal)> = rows
                .iter()
                .map(|r| (r.get::<u64, _>("ID"), r.get::<Decimal, _>("DEUDA_CAPITAL")))
                .collect();
            let total_cap: Decimal = clients.iter().map(|(_, c)| *c).sum();

            let (meta_grupo_opt, motivo_cero) =
                Self::resolve_group_meta_rule(t_canal, &g_norm, &c_norm, &rules, &eligibles);

            let (allocations, es_cero, motivo_final, meta_grupo_val) = match meta_grupo_opt {
                None => {
                    let motivo = motivo_cero.unwrap_or("SIN_REGLA");
                    if motivo == "SIN_REGLA" || motivo == "GESTOR_NO_ELEGIBLE" {
                        diagnostics.push(MetaValidationDiagnostic {
                            severity: "WARN".into(),
                            code: motivo.into(),
                            group_key: format!(
                                "{}|{}|{}|{}",
                                periodo,
                                t_canal.as_str(),
                                g_norm,
                                c_norm
                            ),
                            detail: format!("Grupo sin meta asignable ({motivo})"),
                        });
                    }
                    (
                        clients
                            .iter()
                            .map(|(id, _)| (*id, Decimal::new(0, 2)))
                            .collect::<Vec<_>>(),
                        1i8,
                        Some(motivo),
                        Decimal::new(0, 2),
                    )
                }
                Some(mg) if mg.is_zero() => (
                    clients
                        .iter()
                        .map(|(id, _)| (*id, Decimal::new(0, 2)))
                        .collect::<Vec<_>>(),
                    1i8,
                    motivo_cero.or(Some("REGLA_META_CERO")),
                    Decimal::new(0, 2),
                ),
                Some(mg) if total_cap <= Decimal::ZERO => {
                    diagnostics.push(MetaValidationDiagnostic {
                        severity: "WARN".into(),
                        code: "GROUP_ZERO_CAPITAL".into(),
                        group_key: format!(
                            "{}|{}|{}|{}",
                            periodo,
                            t_canal.as_str(),
                            g_norm,
                            c_norm
                        ),
                        detail: format!("Grupo con meta {} pero capital <= 0", mg),
                    });
                    (
                        clients
                            .iter()
                            .map(|(id, _)| (*id, Decimal::new(0, 2)))
                            .collect::<Vec<_>>(),
                        1i8,
                        Some("GRUPO_SIN_CAPITAL"),
                        mg,
                    )
                }
                Some(mg) => {
                    let dist = distribute_group_meta(mg, &clients)?;
                    (dist, 0i8, None, mg)
                }
            };

            let cap_map: HashMap<u64, Decimal> = clients.into_iter().collect();
            let upsert_dist = format!(
                "INSERT INTO `{reports_db}`.`asignaciones_metas_distribucion` \
                 (PERIODO, REPORTE_ID, T_CANAL, NUEVO_GESTOR, COSECHA, CAPITAL_CLIENTE, CAPITAL_TOTAL_GRUPO, META_GRUPO, META_ASIGNADA, ES_META_CERO, MOTIVO_META_CERO) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                 T_CANAL = VALUES(T_CANAL), NUEVO_GESTOR = VALUES(NUEVO_GESTOR), COSECHA = VALUES(COSECHA), \
                 CAPITAL_CLIENTE = VALUES(CAPITAL_CLIENTE), CAPITAL_TOTAL_GRUPO = VALUES(CAPITAL_TOTAL_GRUPO), \
                 META_GRUPO = VALUES(META_GRUPO), META_ASIGNADA = VALUES(META_ASIGNADA), \
                 ES_META_CERO = VALUES(ES_META_CERO), MOTIVO_META_CERO = VALUES(MOTIVO_META_CERO)"
            );
            let upd_asig = format!(
                "UPDATE `{reports_db}`.`asignaciones` SET META = ? WHERE ID = ? AND PERIODO = ?"
            );

            for (id, meta_cliente) in allocations {
                let cap = cap_map.get(&id).copied().unwrap_or_default();
                sqlx::query(&upsert_dist)
                    .bind(periodo)
                    .bind(id)
                    .bind(t_canal.as_str())
                    .bind(&g_norm)
                    .bind(&c_norm)
                    .bind(cap)
                    .bind(total_cap)
                    .bind(meta_grupo_val)
                    .bind(meta_cliente)
                    .bind(es_cero)
                    .bind(motivo_final)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones_metas_distribucion upsert"),
                        source: e,
                    })?;
                sqlx::query(&upd_asig)
                    .bind(meta_cliente)
                    .bind(id)
                    .bind(periodo)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones incremental meta update"),
                        source: e,
                    })?;
                updated_rows += 1;
            }
        }

        if is_dry_run {
            tx.rollback()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{reports_db} meta incremental dry_run rollback"),
                    source: e,
                })?;
        } else {
            tx.commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{reports_db} meta incremental commit"),
                    source: e,
                })?;
        }

        Ok((updated_rows, diagnostics))
    }

    async fn load_meta_rules<'e, E>(
        executor: E,
        reports_db: &str,
        periodo: u32,
    ) -> Result<HashMap<(TCanal, String), MetaRuleSpec>>
    where
        E: sqlx::Executor<'e, Database = sqlx::MySql>,
    {
        let rows = sqlx::query(&format!(
            "SELECT PERIODO, T_CANAL, COSECHA, ALCANCE, META \
             FROM `{reports_db}`.`asignaciones_metas_reglas` \
             WHERE PERIODO = ? AND ACTIVO = 1"
        ))
        .bind(periodo)
        .fetch_all(executor)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_metas_reglas"),
            source: e,
        })?;

        let mut specs = Vec::with_capacity(rows.len());
        let mut map = HashMap::with_capacity(rows.len());
        for r in rows {
            let t_canal_raw: String = r.get("T_CANAL");
            let t_canal = TCanal::parse(&t_canal_raw).ok_or_else(|| {
                ReportError::ExecutionFailed(format!(
                    "T_CANAL inválido '{}' en asignaciones_metas_reglas",
                    t_canal_raw
                ))
            })?;
            let alcance_raw: String = r.get("ALCANCE");
            let alcance = AlcanceMeta::parse(&alcance_raw).ok_or_else(|| {
                ReportError::ExecutionFailed(format!(
                    "ALCANCE inválido '{}' en asignaciones_metas_reglas",
                    alcance_raw
                ))
            })?;
            let cosecha: Option<String> =
                r.try_get("COSECHA").ok().flatten().and_then(|s: String| {
                    let t = s.trim().to_string();
                    if t.is_empty() {
                        None
                    } else {
                        Some(t)
                    }
                });
            let meta: Decimal = r.get("META");
            let spec = MetaRuleSpec {
                periodo,
                t_canal,
                cosecha: cosecha.clone(),
                alcance,
                meta,
            };
            let c_key = cosecha
                .as_deref()
                .map(normalize_label)
                .unwrap_or_else(|| "__ALL__".to_string());
            specs.push(spec.clone());
            map.insert((t_canal, c_key), spec);
        }
        validate_meta_rules(&specs)?;
        Ok(map)
    }

    async fn load_eligible_gestores<'e, E>(
        executor: E,
        reports_db: &str,
        periodo: u32,
    ) -> Result<HashMap<TCanal, HashSet<String>>>
    where
        E: sqlx::Executor<'e, Database = sqlx::MySql>,
    {
        let rows = sqlx::query(&format!(
            "SELECT T_CANAL, GESTOR \
             FROM `{reports_db}`.`asignaciones_asesores_elegibles` \
             WHERE PERIODO = ? AND ACTIVO = 1"
        ))
        .bind(periodo)
        .fetch_all(executor)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_asesores_elegibles"),
            source: e,
        })?;

        let mut map: HashMap<TCanal, HashSet<String>> = HashMap::new();
        for r in rows {
            let tc_raw: String = r.get("T_CANAL");
            let Some(tc) = TCanal::parse(&tc_raw) else {
                continue;
            };
            let gestor: String = r.get("GESTOR");
            map.entry(tc).or_default().insert(normalize_label(&gestor));
        }
        Ok(map)
    }

    fn resolve_group_meta_rule(
        t_canal: TCanal,
        g_norm: &str,
        c_norm: &str,
        rules: &HashMap<(TCanal, String), MetaRuleSpec>,
        eligibles: &HashMap<TCanal, HashSet<String>>,
    ) -> (Option<Decimal>, Option<&'static str>) {
        if is_zero_meta_gestor(g_norm) {
            return (Some(Decimal::new(0, 2)), Some("GESTOR_META_CERO"));
        }
        match t_canal {
            TCanal::Judicial => (Some(Decimal::new(0, 2)), Some("CANAL_JUDICIAL")),
            TCanal::KpInvest => {
                if let Some(set) = eligibles.get(&TCanal::KpInvest) {
                    if !set.is_empty() && !set.contains(g_norm) {
                        return (None, Some("GESTOR_NO_ELEGIBLE"));
                    }
                }
                match rules.get(&(TCanal::KpInvest, "__ALL__".to_string())) {
                    Some(rule) => (Some(rule.meta), None),
                    None => (None, Some("SIN_REGLA")),
                }
            }
            TCanal::Out => {
                if let Some(set) = eligibles.get(&TCanal::Out) {
                    if !set.is_empty() && !set.contains(g_norm) {
                        return (None, Some("GESTOR_NO_ELEGIBLE"));
                    }
                }
                match rules.get(&(TCanal::Out, c_norm.to_string())) {
                    Some(rule) => (Some(rule.meta), None),
                    None => (None, Some("SIN_REGLA")),
                }
            }
        }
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

        // 1. Verificar tabla de exclusiones dinámica del periodo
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

        // 2. Cargar catálogo MC (PK productiva: SITUACION, sin ID)
        let mc_rows = sqlx::query(&format!(
            "SELECT SITUACION, MC FROM `{reports_db}`.`asignaciones_catalogo_mc` WHERE ACTIVO = 1"
        ))
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_catalogo_mc"),
            source: e,
        })?;
        let mut mc_catalog: HashMap<String, CategoriaMc> = HashMap::new();
        for r in mc_rows {
            let sit: String = r.get("SITUACION");
            let mc: String = r.get("MC");
            if let Some(valid_mc) = CategoriaMc::parse(&mc) {
                mc_catalog.insert(normalize_tipificacion(&sit), valid_mc);
                mc_catalog.insert(normalize_label(&sit), valid_mc);
            }
        }

        // 3. Cargar reglas canónicas de metas (`asignaciones_metas_reglas`) y elegibles
        let rules = Self::load_meta_rules(target_pool, reports_db, periodo).await?;
        let eligibles = Self::load_eligible_gestores(target_pool, reports_db, periodo).await?;

        // 4. Cargar exclusiones existentes del periodo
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
            excluded_keys.insert((
                r.get::<String, _>("DOCUMENTO"),
                r.get::<String, _>("ENTIDAD"),
                r.get::<String, _>("COSECHA"),
            ));
        }

        // 5. Validar consistencia de `fecha_compra` en `clientes_cuentas` por (entidad, cosecha)
        let inconsistent_fc: Vec<(String, String, i64)> = sqlx::query(&format!(
            "SELECT COALESCE(entidad, '') AS entidad, COALESCE(cosecha, '') AS cosecha, COUNT(DISTINCT fecha_compra) AS cnt \
             FROM `{replica_schema}`.`clientes_cuentas` \
             WHERE fecha_compra IS NOT NULL \
             GROUP BY COALESCE(entidad, ''), COALESCE(cosecha, '') \
             HAVING COUNT(DISTINCT fecha_compra) > 1"
        ))
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{replica_schema}.clientes_cuentas fecha_compra check"),
            source: e,
        })?
        .into_iter()
        .map(|r| (r.get("entidad"), r.get("cosecha"), r.get("cnt")))
        .collect();
        for (ent, cos, cnt) in inconsistent_fc {
            summary.diagnostics.push(MetaValidationDiagnostic {
                severity: "WARN".into(),
                code: "FECHA_COMPRA_INCONSISTENT".into(),
                group_key: format!("{}|{}", ent, cos),
                detail: format!(
                    "Se detectaron {} fechas de compra distintas en la cosecha",
                    cnt
                ),
            });
        }

        let mut tx = target_pool
            .begin()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: format!("{reports_db} asignaciones_v2 tx"),
                source: e,
            })?;

        // 6. Si el periodo NO existe aún en `asignaciones`, generar fotografía de apertura real
        //    usando la ÚLTIMA asignación aprobada por cuenta (`fecha_solicitud DESC, id DESC`),
        //    NUNCA `MAX(gestor_nombre)` y sin multiplicar capital.
        let existing_count: i64 = sqlx::query(&format!(
            "SELECT COUNT(*) FROM `{reports_db}`.`asignaciones` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones count"),
            source: e,
        })?
        .get(0);

        if existing_count == 0 {
            let insert_sql = format!(
                "INSERT INTO `{reports_db}`.`asignaciones` \
                 (PERIODO, CADENA, DOCUMENTO, TITULAR, ENTIDAD, COSECHA, DEPARTAMENTO, ANIO_CASTIGO, \
                  GESTOR_ASIGNADO, NUEVO_GESTOR, FLG_CLIENTES, FLG_CUENTAS, \
                  DEUDA_CAPITAL, INTERES, DEUDA_TOTAL, ACUM_PAGO, META, \
                  SEGMENTO, SUBSEGMENTO, SITUACION, MC, CANAL, T_CANAL, ESTADO_PAGO) \
                 WITH latest_asig AS ( \
                     SELECT \
                         ac.cliente_cuenta_id, \
                         ac.numdoc, \
                         ac.operacion, \
                         COALESCE(NULLIF(TRIM(u.name), ''), NULLIF(TRIM(ac.name), '')) AS gestor_nombre, \
                         ac.fecha_solicitud, \
                         ac.id, \
                         ROW_NUMBER() OVER ( \
                             PARTITION BY COALESCE(CAST(ac.cliente_cuenta_id AS CHAR), CONCAT(ac.numdoc, '|', ac.operacion)) \
                             ORDER BY ac.fecha_solicitud DESC, ac.id DESC \
                         ) AS rn \
                     FROM `{replica_schema}`.`asignar_clientes` ac \
                     LEFT JOIN `{replica_schema}`.`users` u ON u.id = ac.asesor_destino_user_id \
                     WHERE ac.estado = 'aprobada' \
                 ), \
                 cuentas_resueltas AS ( \
                     SELECT \
                         cc.id AS cuenta_id, \
                         cc.numdoc, \
                         COALESCE(cc.entidad, '') AS entidad, \
                         COALESCE(cc.cosecha, '') AS cosecha, \
                         cc.nombre, \
                         cc.dpto, \
                         YEAR(cc.fecha_castigo) AS anio_castigo, \
                         COALESCE(cc.deuda_capital, 0.00) AS deuda_capital, \
                         COALESCE(cc.interes, 0.00) AS interes, \
                         COALESCE(cc.deuda_total, 0.00) AS deuda_total, \
                         COALESCE(la_id.gestor_nombre, la_op.gestor_nombre, 'SIN ASIGNAR') AS gestor_resuelto, \
                         COALESCE(la_id.fecha_solicitud, la_op.fecha_solicitud) AS fecha_asig, \
                         COALESCE(la_id.id, la_op.id, 0) AS asig_id \
                     FROM `{replica_schema}`.`clientes_cuentas` cc \
                     LEFT JOIN latest_asig la_id \
                         ON la_id.rn = 1 AND la_id.cliente_cuenta_id = cc.id \
                     LEFT JOIN latest_asig la_op \
                         ON la_op.rn = 1 AND la_id.cliente_cuenta_id IS NULL \
                        AND la_op.cliente_cuenta_id IS NULL \
                        AND la_op.numdoc = cc.numdoc AND la_op.operacion = cc.operacion \
                     WHERE cc.numdoc IS NOT NULL AND TRIM(cc.numdoc) <> '' \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM `{reports_db}`.`{exclusions_table}` ex \
                           WHERE ex.PERIODO = ? \
                             AND ex.DOCUMENTO = cc.numdoc \
                             AND COALESCE(ex.ENTIDAD, '') = COALESCE(cc.entidad, '') \
                             AND COALESCE(ex.COSECHA, '') = COALESCE(cc.cosecha, '') \
                       ) \
                 ), \
                 grupo_gestor AS ( \
                     SELECT \
                         numdoc, entidad, cosecha, gestor_resuelto, \
                         ROW_NUMBER() OVER ( \
                             PARTITION BY numdoc, entidad, cosecha \
                             ORDER BY fecha_asig DESC, asig_id DESC, cuenta_id DESC \
                         ) AS rn \
                     FROM cuentas_resueltas \
                 ) \
                 SELECT \
                     ? AS PERIODO, \
                     CONCAT(cr.numdoc, '-', cr.entidad, '-', cr.cosecha) AS CADENA, \
                     cr.numdoc AS DOCUMENTO, \
                     MIN(cr.nombre) AS TITULAR, \
                     cr.entidad AS ENTIDAD, \
                     cr.cosecha AS COSECHA, \
                     MIN(cr.dpto) AS DEPARTAMENTO, \
                     MIN(cr.anio_castigo) AS ANIO_CASTIGO, \
                     gg.gestor_resuelto AS GESTOR_ASIGNADO, \
                     gg.gestor_resuelto AS NUEVO_GESTOR, \
                     1 AS FLG_CLIENTES, \
                     COUNT(*) AS FLG_CUENTAS, \
                     SUM(cr.deuda_capital) AS DEUDA_CAPITAL, \
                     SUM(cr.interes) AS INTERES, \
                     SUM(cr.deuda_total) AS DEUDA_TOTAL, \
                     0.00 AS ACUM_PAGO, \
                     0.00 AS META, \
                     NULL AS SEGMENTO, \
                     NULL AS SUBSEGMENTO, \
                     'SIN GESTION' AS SITUACION, \
                     'SG' AS MC, \
                     CASE WHEN UPPER(TRIM(gg.gestor_resuelto)) IN ('ESCALL','BKC','JYC','FINANCOBRO','GISELLA GAONA') THEN 'EXTERNO' ELSE 'INTERNO' END AS CANAL, \
                     CASE \
                         WHEN UPPER(TRIM(gg.gestor_resuelto)) IN ('ALFREDO TAKACH','SUSANA ALVARADO') OR UPPER(TRIM(gg.gestor_resuelto)) LIKE '%JUDICIAL%' THEN 'JUDICIAL' \
                         WHEN UPPER(TRIM(gg.gestor_resuelto)) IN ('ESCALL','BKC','JYC','FINANCOBRO','GISELLA GAONA') THEN 'OUT' \
                         ELSE 'KP INVEST' \
                     END AS T_CANAL, \
                     'SINPAGOS' AS ESTADO_PAGO \
                 FROM cuentas_resueltas cr \
                 INNER JOIN grupo_gestor gg \
                     ON gg.rn = 1 AND gg.numdoc = cr.numdoc AND gg.entidad = cr.entidad AND gg.cosecha = cr.cosecha \
                 WHERE UPPER(TRIM(gg.gestor_resuelto)) NOT IN ('CANCELADOS','CANCELADO','CONSORCIO DE ABOGADOS DEL PERU','CONSORCIO DE ABOGADOS DEL PERÚ','RECUPERA ASOCIADOS','FINANCOBRO') \
                   AND UPPER(TRIM(gg.gestor_resuelto)) NOT LIKE '%SEMBRANDO%' \
                 GROUP BY cr.numdoc, cr.entidad, cr.cosecha, gg.gestor_resuelto"
            );
            sqlx::query(&insert_sql)
                .bind(periodo)
                .bind(periodo)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones insert opening"),
                    source: e,
                })?;

            // Aplicar overrides del catálogo mantenible (`asignaciones_catalogo_canales` + `asignaciones_asesores_elegibles`)
            // sobre las filas recién abiertas del periodo.
            let canal_catalog = load_canal_catalog(target_pool, reports_db, periodo).await?;
            for (gestor_norm, (canal, t_canal)) in &canal_catalog {
                sqlx::query(&format!(
                    "UPDATE `{reports_db}`.`asignaciones` \
                     SET CANAL = ?, T_CANAL = ? \
                     WHERE PERIODO = ? \
                       AND UPPER(TRIM(REPLACE(COALESCE(NULLIF(TRIM(NUEVO_GESTOR), ''), GESTOR_ASIGNADO), CONVERT(0xC2A0 USING utf8mb4), ' '))) = ? \
                       AND (NOT (CANAL <=> ?) OR NOT (T_CANAL <=> ?))"
                ))
                .bind(*canal)
                .bind(t_canal.as_str())
                .bind(periodo)
                .bind(gestor_norm)
                .bind(*canal)
                .bind(t_canal.as_str())
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones catalog canal sync"),
                    source: e,
                })?;
            }
        }

        // 7a. Sincronizar catálogo ligero `asignaciones_cosechas_fechas` desde `clientes_cuentas.fecha_compra`,
        //     metadatos dinámicos del periodo en `asignaciones_periodo_metadata`, heredar campos comerciales/demográficos
        //     del periodo anterior en filas recién abiertas y sincronizar `asignaciones_gestiones_mensuales`.
        Self::sync_powerquery_cosechas_and_metadata_tx(
            &mut tx,
            replica_schema,
            reports_db,
            periodo,
        )
        .await?;
        if existing_count == 0 {
            Self::enrich_opening_commercial_fields_tx(&mut tx, reports_db, periodo).await?;
        }
        Self::normalize_departamento_and_zona_tx(&mut tx, replica_schema, reports_db, periodo)
            .await?;
        Self::sync_monthly_gestiones_tx(&mut tx, reports_db, periodo, false).await?;

        // 7b. Preservar `asignaciones_cuentas_apertura` existente para periodos ya publicados;
        //    poblar solo si el periodo aún no tiene mapa de apertura (PK real: `periodo, cuenta_id`).
        let existing_apertura: i64 = sqlx::query(&format!(
            "SELECT COUNT(*) FROM `{reports_db}`.`asignaciones_cuentas_apertura` WHERE periodo = ?"
        ))
        .bind(periodo)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_cuentas_apertura count"),
            source: e,
        })?
        .get(0);

        if existing_apertura == 0 {
            let ap_res = sqlx::query(&format!(
                "INSERT IGNORE INTO `{reports_db}`.`asignaciones_cuentas_apertura` \
                 (periodo, reporte_id, cuenta_id, numdoc, operacion) \
                 SELECT a.PERIODO, a.ID, cc.id, cc.numdoc, COALESCE(cc.operacion, '') \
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
            summary.cuentas_apertura = ap_res.rows_affected();
        } else {
            summary.cuentas_apertura = existing_apertura as u64;
        }

        // 8. Vinculación estricta PERIODO + PAGO_ID + REPORTE_ID (Sección 7)
        //    - Cada pago se identifica exclusivamente por `pagos.id` (no deduplicar por monto/fecha/op).
        //    - Excluye pagos del mes vigente (`periodo_pago < periodo`) de la fotografía de apertura.
        //    - Diferencia VINCULADO, AMBIGUO, SIN_CORRESPONDENCIA y CARTERA_EXCLUIDA.
        let rep_max_pago_period = Self::link_and_aggregate_payments_tx(
            &mut tx,
            replica_schema,
            reports_db,
            periodo,
            &exclusions_table,
            &mut summary,
        )
        .await?;

        // 9. Cargar promesas aprobadas incumplidas (< periodo; nunca futuras) por reporte_id
        let rep_max_breached_promise =
            Self::load_breached_promises_tx(&mut tx, replica_schema, reports_db, periodo).await?;

        // 10. Leer registros activos del periodo para distribución de metas (T_CANAL) y SITUACION/MC
        let asig_rows = sqlx::query(&format!(
            "SELECT ID, DOCUMENTO, COALESCE(ENTIDAD, '') AS ENTIDAD, COALESCE(COSECHA, '') AS COSECHA, \
                    GESTOR_ASIGNADO, NUEVO_GESTOR, DEUDA_CAPITAL, \
                    COALESCE(NULLIF(TRIM(T_CANAL), ''), 'KP INVEST') AS T_CANAL, \
                    SITUACION, MEJOR_REACCION \
             FROM `{reports_db}`.`asignaciones` \
             WHERE PERIODO = ? ORDER BY ID ASC"
        ))
        .bind(periodo)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones read active"),
            source: e,
        })?;

        struct AsigRow {
            id: u64,
            cosecha: String,
            gestor_vigente: String,
            t_canal: TCanal,
            capital: Decimal,
            situacion: Option<String>,
            mejor_reaccion: Option<String>,
        }

        let mut rows: Vec<AsigRow> = Vec::with_capacity(asig_rows.len());
        let mut unique_docs: HashSet<String> = HashSet::new();
        for r in asig_rows {
            let id: u64 = r.get("ID");
            let doc: String = r.get("DOCUMENTO");
            let ent: String = r.get("ENTIDAD");
            let cos: String = r.get("COSECHA");
            if excluded_keys.contains(&(doc.clone(), ent, cos.clone())) {
                continue;
            }
            let g_asig: String = r.get("GESTOR_ASIGNADO");
            let g_nuevo: Option<String> = r.try_get("NUEVO_GESTOR").ok().flatten();
            let gestor_vigente = g_nuevo
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(g_asig.trim())
                .to_string();
            if is_excluded_operational_gestor(&gestor_vigente) {
                continue;
            }
            let tc_raw: String = r.get("T_CANAL");
            let t_canal = TCanal::parse(&tc_raw).unwrap_or(TCanal::KpInvest);
            let capital: Decimal = r.get("DEUDA_CAPITAL");
            let situacion: Option<String> = r.try_get("SITUACION").ok().flatten();
            let mejor_reaccion: Option<String> = r.try_get("MEJOR_REACCION").ok().flatten();

            unique_docs.insert(doc);
            summary.capital_total += capital;
            rows.push(AsigRow {
                id,
                cosecha: cos,
                gestor_vigente,
                t_canal,
                capital,
                situacion,
                mejor_reaccion,
            });
        }
        summary.registros_asignacion = rows.len() as u64;
        summary.documentos_unicos = unique_docs.len() as u64;

        // 11. Distribución de metas hacia `asignaciones_metas_distribucion` (NUNCA DELETE en `asignaciones_metas`!)
        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_metas_distribucion` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_metas_distribucion delete"),
            source: e,
        })?;

        let mut groups: BTreeMap<(TCanal, String, String), Vec<(u64, Decimal)>> = BTreeMap::new();
        let mut zero_rows: Vec<(u64, TCanal, String, String, Decimal, &'static str)> = Vec::new();
        let mut row_meta_final: HashMap<u64, Decimal> = HashMap::with_capacity(rows.len());

        for r in &rows {
            let g_norm = normalize_label(&r.gestor_vigente);
            let c_norm = normalize_label(&r.cosecha);
            if r.t_canal == TCanal::Judicial {
                zero_rows.push((r.id, r.t_canal, g_norm, c_norm, r.capital, "CANAL_JUDICIAL"));
                row_meta_final.insert(r.id, Decimal::new(0, 2));
                continue;
            }
            if is_zero_meta_gestor(&r.gestor_vigente) {
                zero_rows.push((
                    r.id,
                    r.t_canal,
                    g_norm,
                    c_norm,
                    r.capital,
                    "GESTOR_META_CERO",
                ));
                row_meta_final.insert(r.id, Decimal::new(0, 2));
                continue;
            }
            let group_cosecha = match r.t_canal {
                TCanal::Out => c_norm,
                TCanal::KpInvest | TCanal::Judicial => String::new(),
            };
            groups
                .entry((r.t_canal, g_norm, group_cosecha))
                .or_default()
                .push((r.id, r.capital));
        }

        let insert_dist_sql = format!(
            "INSERT INTO `{reports_db}`.`asignaciones_metas_distribucion` \
             (PERIODO, REPORTE_ID, T_CANAL, NUEVO_GESTOR, COSECHA, CAPITAL_CLIENTE, CAPITAL_TOTAL_GRUPO, META_GRUPO, META_ASIGNADA, ES_META_CERO, MOTIVO_META_CERO) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        );

        summary.registros_meta_cero = zero_rows.len() as u64;
        for (id, tc, g_norm, c_norm, cap, motivo) in zero_rows {
            sqlx::query(&insert_dist_sql)
                .bind(periodo)
                .bind(id)
                .bind(tc.as_str())
                .bind(&g_norm)
                .bind(&c_norm)
                .bind(cap)
                .bind(Decimal::new(0, 2))
                .bind(Decimal::new(0, 2))
                .bind(Decimal::new(0, 2))
                .bind(1i8)
                .bind(motivo)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_metas_distribucion zero insert"),
                    source: e,
                })?;
        }

        // Rastrear grupos OUT con capital para detectar objetivos OUT no distribuidos (Sección 16)
        let mut out_covered_cosechas: HashMap<String, HashSet<String>> = HashMap::new();

        for ((tc, g_norm, c_norm), clients) in groups {
            let total_cap: Decimal = clients.iter().map(|(_, cap)| *cap).sum();
            let (meta_opt, motivo_cero) =
                Self::resolve_group_meta_rule(tc, &g_norm, &c_norm, &rules, &eligibles);

            let Some(meta_grupo) = meta_opt else {
                let code = motivo_cero.unwrap_or("SIN_REGLA");
                summary.diagnostics.push(MetaValidationDiagnostic {
                    severity: "WARN".into(),
                    code: code.into(),
                    group_key: format!("{}|{}|{}|{}", periodo, tc.as_str(), g_norm, c_norm),
                    detail: format!("Grupo sin regla o gestor no elegible ({code})"),
                });
                summary.registros_meta_cero += clients.len() as u64;
                for (id, cap) in clients {
                    row_meta_final.insert(id, Decimal::new(0, 2));
                    sqlx::query(&insert_dist_sql)
                        .bind(periodo)
                        .bind(id)
                        .bind(tc.as_str())
                        .bind(&g_norm)
                        .bind(&c_norm)
                        .bind(cap)
                        .bind(total_cap)
                        .bind(Decimal::new(0, 2))
                        .bind(Decimal::new(0, 2))
                        .bind(1i8)
                        .bind(code)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!("{reports_db}.asignaciones_metas_distribucion no_rule"),
                            source: e,
                        })?;
                }
                continue;
            };

            if meta_grupo.is_zero() {
                if tc == TCanal::Out {
                    out_covered_cosechas
                        .entry(g_norm.clone())
                        .or_default()
                        .insert(c_norm.clone());
                }
                summary.registros_meta_cero += clients.len() as u64;
                for (id, cap) in clients {
                    row_meta_final.insert(id, Decimal::new(0, 2));
                    sqlx::query(&insert_dist_sql)
                        .bind(periodo)
                        .bind(id)
                        .bind(tc.as_str())
                        .bind(&g_norm)
                        .bind(&c_norm)
                        .bind(cap)
                        .bind(total_cap)
                        .bind(Decimal::new(0, 2))
                        .bind(Decimal::new(0, 2))
                        .bind(1i8)
                        .bind("REGLA_META_CERO")
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!(
                                "{reports_db}.asignaciones_metas_distribucion rule_zero"
                            ),
                            source: e,
                        })?;
                }
                continue;
            }

            if total_cap <= Decimal::ZERO {
                summary.diagnostics.push(MetaValidationDiagnostic {
                    severity: "WARN".into(),
                    code: "GROUP_ZERO_CAPITAL".into(),
                    group_key: format!("{}|{}|{}|{}", periodo, tc.as_str(), g_norm, c_norm),
                    detail: format!(
                        "Grupo con meta {} pero capital total <= 0; importe no distribuido",
                        meta_grupo
                    ),
                });
                summary.registros_meta_cero += clients.len() as u64;
                for (id, cap) in clients {
                    row_meta_final.insert(id, Decimal::new(0, 2));
                    sqlx::query(&insert_dist_sql)
                        .bind(periodo)
                        .bind(id)
                        .bind(tc.as_str())
                        .bind(&g_norm)
                        .bind(&c_norm)
                        .bind(cap)
                        .bind(total_cap)
                        .bind(meta_grupo)
                        .bind(Decimal::new(0, 2))
                        .bind(1i8)
                        .bind("GRUPO_SIN_CAPITAL")
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!(
                                "{reports_db}.asignaciones_metas_distribucion zero_cap"
                            ),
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
            if tc == TCanal::Out {
                out_covered_cosechas
                    .entry(g_norm.clone())
                    .or_default()
                    .insert(c_norm.clone());
            }

            let cap_lookup: HashMap<u64, Decimal> = clients.into_iter().collect();
            for (id, meta_cliente) in distributed {
                row_meta_final.insert(id, meta_cliente);
                let cap = cap_lookup.get(&id).copied().unwrap_or_default();
                sqlx::query(&insert_dist_sql)
                    .bind(periodo)
                    .bind(id)
                    .bind(tc.as_str())
                    .bind(&g_norm)
                    .bind(&c_norm)
                    .bind(cap)
                    .bind(total_cap)
                    .bind(meta_grupo)
                    .bind(meta_cliente)
                    .bind(0i8)
                    .bind(Option::<String>::None)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones_metas_distribucion insert"),
                        source: e,
                    })?;
            }
        }

        // Reportar cosechas OUT con meta positiva donde una empresa elegible no tuvo capital (Sección 16)
        if let Some(out_companies) = eligibles.get(&TCanal::Out) {
            for company in out_companies {
                let covered = out_covered_cosechas.get(company);
                for ((tc, cos_key), rule) in &rules {
                    if *tc == TCanal::Out
                        && rule.meta > Decimal::ZERO
                        && !covered.is_some_and(|s| s.contains(cos_key))
                    {
                        summary.diagnostics.push(MetaValidationDiagnostic {
                            severity: "WARN".into(),
                            code: "UNALLOCATED_META_OBJECTIVE".into(),
                            group_key: format!("{}|OUT|{}|{}", periodo, company, cos_key),
                            detail: format!(
                                "Empresa {} sin capital elegible en cosecha {}; objetivo {} no distribuido",
                                company, cos_key, rule.meta
                            ),
                        });
                    }
                }
            }
        }

        // 12. Persistir `META`, `SEGMENTO = NULL`, `SUBSEGMENTO = NULL`, `SITUACION` (vacío -> SIN GESTION) y `MC`
        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_tipificaciones_desconocidas` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_tipificaciones_desconocidas delete"),
            source: e,
        })?;

        let mut unknown_tips: HashMap<String, u32> = HashMap::new();
        let upd_asig_sql = format!(
            "UPDATE `{reports_db}`.`asignaciones` \
             SET META = ?, SEGMENTO = NULL, SUBSEGMENTO = NULL, SITUACION = ?, MC = ? \
             WHERE ID = ? AND PERIODO = ?"
        );
        for r in &rows {
            let meta_val = row_meta_final
                .get(&r.id)
                .copied()
                .unwrap_or_else(|| Decimal::new(0, 2));
            let (sit_final, mc_opt, is_unknown) = classify_effective_situacion(
                periodo,
                rep_max_pago_period.get(&r.id).copied(),
                rep_max_breached_promise.get(&r.id).copied(),
                r.mejor_reaccion.as_deref(),
                r.situacion.as_deref(),
                &mc_catalog,
            )?;
            if is_unknown {
                *unknown_tips.entry(sit_final.clone()).or_insert(0) += 1;
            }
            let mc_str = mc_opt.map(|c| c.as_str().to_string());
            sqlx::query(&upd_asig_sql)
                .bind(meta_val)
                .bind(&sit_final)
                .bind(&mc_str)
                .bind(r.id)
                .bind(periodo)
                .execute(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones update meta/sit/mc"),
                    source: e,
                })?;
        }

        summary.tipificaciones_desconocidas = unknown_tips.len() as u64;
        for (tip, count) in unknown_tips {
            sqlx::query(&format!(
                "INSERT INTO `{reports_db}`.`asignaciones_tipificaciones_desconocidas` (PERIODO, TIPIFICACION, OCURRENCIAS) \
                 VALUES (?, ?, ?)"
            ))
            .bind(periodo)
            .bind(&tip)
            .bind(count)
            .execute(&mut *tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones_tipificaciones_desconocidas insert"),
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

    async fn link_and_aggregate_payments_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
        exclusions_table: &str,
        summary: &mut AsignacionesV2Summary,
    ) -> Result<HashMap<u64, u32>> {
        // Cargar mapa de apertura (periodo, reporte_id, numdoc, operacion) + (entidad, cosecha) de asignaciones
        let apertura_rows = sqlx::query(&format!(
            "SELECT aca.reporte_id, aca.numdoc, aca.operacion, \
                    COALESCE(a.ENTIDAD, '') AS entidad, COALESCE(a.COSECHA, '') AS cosecha \
             FROM `{reports_db}`.`asignaciones_cuentas_apertura` aca \
             INNER JOIN `{reports_db}`.`asignaciones` a \
                 ON a.ID = aca.reporte_id AND a.PERIODO = aca.periodo \
             WHERE aca.periodo = ?"
        ))
        .bind(periodo)
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_cuentas_apertura read"),
            source: e,
        })?;

        type AperturaCandidate = (u64, String, String);
        let mut by_doc_op: HashMap<(String, String), Vec<AperturaCandidate>> = HashMap::new();
        let mut by_doc: HashMap<String, Vec<AperturaCandidate>> = HashMap::new();
        for r in apertura_rows {
            let rep_id: u64 = r.get("reporte_id");
            let doc: String = r.get("numdoc");
            let op: String = r.get("operacion");
            let ent: String = r.get("entidad");
            let cos: String = r.get("cosecha");
            let entry = (rep_id, normalize_label(&ent), normalize_label(&cos));
            if !op.trim().is_empty() {
                by_doc_op
                    .entry((doc.clone(), op.trim().to_string()))
                    .or_default()
                    .push(entry.clone());
            }
            by_doc.entry(doc).or_default().push(entry);
        }
        for list in by_doc.values_mut() {
            list.sort_by_key(|(id, _, _)| *id);
            list.dedup_by_key(|(id, _, _)| *id);
        }

        // Cargar cartera excluida del periodo para diferenciar CARTERA_EXCLUIDA vs SIN_CORRESPONDENCIA
        let excl_docs: HashSet<String> = sqlx::query(&format!(
            "SELECT DISTINCT DOCUMENTO FROM `{reports_db}`.`{exclusions_table}` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.{exclusions_table} docs"),
            source: e,
        })?
        .into_iter()
        .map(|r| r.get::<String, _>("DOCUMENTO"))
        .collect();

        // Limpiar tablas de pagos del periodo
        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_pagos_vinculados` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_vinculados delete"),
            source: e,
        })?;
        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_pagos_historicos` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_historicos delete"),
            source: e,
        })?;

        // Leer pagos históricos desde 2019 estrictamente anteriores al periodo de apertura (`periodo_pago < periodo`)
        // paginados secuencialmente por `id` (sin OFFSET!)
        let mut last_pago_id: u64 = 0;
        let insert_link_sql = format!(
            "INSERT INTO `{reports_db}`.`asignaciones_pagos_vinculados` \
             (PERIODO, PAGO_ID, REPORTE_ID, PERIODO_PAGO, FECHA_PAGO, MONTO, ESTADO_VINCULO, DETALLE) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        );

        let mut agg_hist: BTreeMap<(u64, u32), Decimal> = BTreeMap::new();
        let mut rep_max_date: HashMap<u64, (u32, NaiveDate)> = HashMap::new();
        let mut rep_total: HashMap<u64, Decimal> = HashMap::new();

        loop {
            let pago_rows = sqlx::query(&format!(
                "SELECT id, numdoc, operacion, entidad, cosecha, COALESCE(monto_pagado, 0.00) AS monto, fecha \
                 FROM `{replica_schema}`.`pagos` \
                 WHERE id > ? \
                   AND fecha IS NOT NULL \
                   AND YEAR(fecha) >= ? \
                   AND CAST(DATE_FORMAT(fecha, '%Y%m') AS UNSIGNED) < ? \
                 ORDER BY id ASC LIMIT 2000"
            ))
            .bind(last_pago_id)
            .bind(PAYMENT_HISTORY_START_YEAR)
            .bind(periodo)
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{replica_schema}.pagos keyset scan"),
                source: e,
            })?;

            if pago_rows.is_empty() {
                break;
            }

            for r in pago_rows {
                let pago_id: u64 = r.get("id");
                last_pago_id = pago_id;
                let numdoc: String = r
                    .try_get::<Option<String>, _>("numdoc")
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let op: String = r
                    .try_get::<Option<String>, _>("operacion")
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let ent: String = r
                    .try_get::<Option<String>, _>("entidad")
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let cos: String = r
                    .try_get::<Option<String>, _>("cosecha")
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let monto: Decimal = r.get("monto");
                let fecha: NaiveDate = r.get("fecha");
                let periodo_pago: u32 = (fecha.year() as u32) * 100 + fecha.month();

                let ent_norm = normalize_label(&ent);
                let cos_norm = normalize_label(&cos);

                // Candidatos por (numdoc, operacion) primero; si operacion vacía, por (numdoc, entidad, cosecha)
                let raw_candidates: Vec<(u64, String, String)> = if !op.trim().is_empty() {
                    by_doc_op
                        .get(&(numdoc.clone(), op.trim().to_string()))
                        .cloned()
                        .unwrap_or_default()
                } else {
                    by_doc.get(&numdoc).cloned().unwrap_or_default()
                };

                let mut matched_ids: Vec<u64> = raw_candidates
                    .into_iter()
                    .filter(|(_, e, c)| {
                        let ent_ok = ent_norm.is_empty() || e.is_empty() || *e == ent_norm;
                        let cos_ok = cos_norm.is_empty() || c.is_empty() || *c == cos_norm;
                        ent_ok && cos_ok
                    })
                    .map(|(id, _, _)| id)
                    .collect();
                matched_ids.sort_unstable();
                matched_ids.dedup();

                let (rep_id_opt, estado, detalle) = if matched_ids.len() == 1 {
                    let rep_id = matched_ids[0];
                    summary.payment_stats.vinculados += 1;
                    summary.payment_stats.monto_vinculado += monto;
                    *agg_hist
                        .entry((rep_id, periodo_pago))
                        .or_insert(Decimal::ZERO) += monto;
                    *rep_total.entry(rep_id).or_insert(Decimal::ZERO) += monto;
                    rep_max_date
                        .entry(rep_id)
                        .and_modify(|(mp, md)| {
                            if fecha > *md {
                                *mp = periodo_pago;
                                *md = fecha;
                            }
                        })
                        .or_insert((periodo_pago, fecha));
                    (Some(rep_id), "VINCULADO", None)
                } else if matched_ids.len() > 1 {
                    summary.payment_stats.ambiguos += 1;
                    summary.payment_stats.monto_ambiguo += monto;
                    (
                        None,
                        "AMBIGUO",
                        Some(format!(
                            "Múltiples candidatos reporte_id: {:?}",
                            matched_ids
                        )),
                    )
                } else if excl_docs.contains(&numdoc) {
                    summary.payment_stats.cartera_excluida += 1;
                    summary.payment_stats.monto_cartera_excluida += monto;
                    (
                        None,
                        "CARTERA_EXCLUIDA",
                        Some("Documento en tabla de exclusiones".into()),
                    )
                } else {
                    summary.payment_stats.sin_correspondencia += 1;
                    summary.payment_stats.monto_sin_correspondencia += monto;
                    (
                        None,
                        "SIN_CORRESPONDENCIA",
                        Some("Sin cuenta coincidente en apertura".into()),
                    )
                };

                sqlx::query(&insert_link_sql)
                    .bind(periodo)
                    .bind(pago_id)
                    .bind(rep_id_opt)
                    .bind(periodo_pago)
                    .bind(fecha)
                    .bind(monto)
                    .bind(estado)
                    .bind(&detalle)
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones_pagos_vinculados insert"),
                        source: e,
                    })?;
            }
        }

        // Persistir `asignaciones_pagos_historicos` (PK productiva: PERIODO, REPORTE_ID, PERIODO_PAGO)
        let insert_hist_sql = format!(
            "INSERT INTO `{reports_db}`.`asignaciones_pagos_historicos` \
             (PERIODO, REPORTE_ID, PERIODO_PAGO, MONTO) VALUES (?, ?, ?, ?)"
        );
        for ((rep_id, per_pago), monto) in &agg_hist {
            sqlx::query(&insert_hist_sql)
                .bind(periodo)
                .bind(*rep_id)
                .bind(*per_pago)
                .bind(*monto)
                .execute(&mut **tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_pagos_historicos insert"),
                    source: e,
                })?;
        }
        summary.pagos_historicos_filas = agg_hist.len() as u64;

        // Resetear pagos de apertura para `periodo` y aplicar totales + ESTADO_PAGO comercial
        sqlx::query(&format!(
            "UPDATE `{reports_db}`.`asignaciones` \
             SET ACUM_PAGO = 0.00, ESTADO_PAGO = 'SINPAGOS' \
             WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones reset pagos"),
            source: e,
        })?;

        let upd_pago_sql = format!(
            "UPDATE `{reports_db}`.`asignaciones` \
             SET ACUM_PAGO = ?, ESTADO_PAGO = ? \
             WHERE ID = ? AND PERIODO = ?"
        );
        for (rep_id, total_monto) in &rep_total {
            let max_per = rep_max_date.get(rep_id).map(|(p, _)| *p);
            let estado_pago = format_estado_pago(periodo, max_per)?;
            sqlx::query(&upd_pago_sql)
                .bind(*total_monto)
                .bind(&estado_pago)
                .bind(*rep_id)
                .bind(periodo)
                .execute(&mut **tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones update pagos"),
                    source: e,
                })?;
        }

        // Conciliación estricta: `asignaciones_pagos_vinculados` == `asignaciones_pagos_historicos` == `asignaciones.ACUM_PAGO`
        let sum_hist: Decimal = sqlx::query(&format!(
            "SELECT COALESCE(SUM(MONTO), 0.00) FROM `{reports_db}`.`asignaciones_pagos_historicos` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_historicos sum"),
            source: e,
        })?
        .get(0);

        let sum_asig: Decimal = sqlx::query(&format!(
            "SELECT COALESCE(SUM(ACUM_PAGO), 0.00) FROM `{reports_db}`.`asignaciones` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones sum pagos"),
            source: e,
        })?
        .get(0);

        summary.pagos_acumulado_total = sum_hist;
        summary.pagos_conciliados =
            sum_hist == sum_asig && sum_hist == summary.payment_stats.monto_vinculado;
        if !summary.pagos_conciliados {
            return Err(ReportError::ExecutionFailed(format!(
                "Descuadre de conciliación de pagos en {}: vinculados={}, historicos={}, asignaciones={}",
                periodo, summary.payment_stats.monto_vinculado, sum_hist, sum_asig
            ))
            .into());
        }

        // Poblar resumen pre-consolidado `asignaciones_pagos_resumen_pq` para consultas Power Query
        // en O(1) por PK `(PERIODO, REPORTE_ID)` sin GROUP BY ni tablas temporales al vuelo.
        Self::sync_powerquery_payment_summary_tx(tx, reports_db, periodo, &agg_hist).await?;

        let rep_max_period: HashMap<u64, u32> = rep_max_date
            .into_iter()
            .map(|(rep_id, (max_p, _))| (rep_id, max_p))
            .collect();
        Ok(rep_max_period)
    }

    async fn sync_powerquery_cosechas_and_metadata_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
    ) -> Result<()> {
        let has_pq_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ('asignaciones_cosechas_fechas', 'asignaciones_periodo_metadata')",
        )
        .bind(reports_db)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db} powerquery tables check"),
            source: e,
        })?;
        if has_pq_tables < 2 {
            return Ok(());
        }

        // 1. Sincronizar FECHA_COMPRA por (ENTIDAD, COSECHA) desde `{replica_schema}.clientes_cuentas`
        sqlx::query(&format!(
            "INSERT INTO `{reports_db}`.`asignaciones_cosechas_fechas` (ENTIDAD, COSECHA, FECHA_COMPRA) \
             SELECT COALESCE(entidad, '') AS ENTIDAD, COALESCE(cosecha, '') AS COSECHA, MIN(fecha_compra) AS FECHA_COMPRA \
             FROM `{replica_schema}`.`clientes_cuentas` \
             WHERE fecha_compra IS NOT NULL \
             GROUP BY COALESCE(entidad, ''), COALESCE(cosecha, '') \
             ON DUPLICATE KEY UPDATE FECHA_COMPRA = VALUES(FECHA_COMPRA)"
        ))
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_cosechas_fechas upsert"),
            source: e,
        })?;

        // 2. Poblar encabezados comerciales dinámicos en `asignaciones_periodo_metadata`
        //    Diferencia explícitamente años completos (`2019..ANIOS_COMPLETOS_HASTA`),
        //    parcial opcional (`TIENE_PARCIAL=1` solo cuando la ventana no inicia en enero)
        //    y últimos 6 meses cerrados.
        let mejor_mes = mejor_gestion_header(periodo)?;
        let rolling = previous_n_periods(periodo, 6)?;
        let rolling_start_year = (rolling[0] / 100) as u16;
        let anios_completos_hasta = rolling_start_year.saturating_sub(1);
        let pay_cols = build_payment_columns_layout(periodo)?;
        let partial_label: Option<String> = pay_cols.iter().find_map(|c| match c.kind {
            PaymentColumnKind::PartialYear { .. } => Some(c.header.clone()),
            _ => None,
        });
        let tiene_parcial: i8 = if partial_label.is_some() { 1 } else { 0 };
        let m_labels: Vec<String> = rolling
            .iter()
            .map(|p| Ok(format!("PAG_{}", format_month_abbr(*p)?)))
            .collect::<Result<Vec<_>>>()?;
        let estado_m1 = format_month_abbr(rolling[5])?;

        sqlx::query(&format!(
            "INSERT INTO `{reports_db}`.`asignaciones_periodo_metadata` \
             (PERIODO, ANIOS_COMPLETOS_HASTA, TIENE_PARCIAL, ETIQUETA_MEJOR_GESTION_MES_ANT, ETIQUETA_ACUM_PARCIAL, \
              ETIQUETA_PAG_M6, ETIQUETA_PAG_M5, ETIQUETA_PAG_M4, ETIQUETA_PAG_M3, ETIQUETA_PAG_M2, ETIQUETA_PAG_M1, \
              PERIODO_M6, PERIODO_M5, PERIODO_M4, PERIODO_M3, PERIODO_M2, PERIODO_M1, ETIQUETA_ESTADO_M1) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE \
              ANIOS_COMPLETOS_HASTA = VALUES(ANIOS_COMPLETOS_HASTA), \
              TIENE_PARCIAL = VALUES(TIENE_PARCIAL), \
              ETIQUETA_MEJOR_GESTION_MES_ANT = VALUES(ETIQUETA_MEJOR_GESTION_MES_ANT), \
              ETIQUETA_ACUM_PARCIAL = VALUES(ETIQUETA_ACUM_PARCIAL), \
              ETIQUETA_PAG_M6 = VALUES(ETIQUETA_PAG_M6), \
              ETIQUETA_PAG_M5 = VALUES(ETIQUETA_PAG_M5), \
              ETIQUETA_PAG_M4 = VALUES(ETIQUETA_PAG_M4), \
              ETIQUETA_PAG_M3 = VALUES(ETIQUETA_PAG_M3), \
              ETIQUETA_PAG_M2 = VALUES(ETIQUETA_PAG_M2), \
              ETIQUETA_PAG_M1 = VALUES(ETIQUETA_PAG_M1), \
              PERIODO_M6 = VALUES(PERIODO_M6), \
              PERIODO_M5 = VALUES(PERIODO_M5), \
              PERIODO_M4 = VALUES(PERIODO_M4), \
              PERIODO_M3 = VALUES(PERIODO_M3), \
              PERIODO_M2 = VALUES(PERIODO_M2), \
              PERIODO_M1 = VALUES(PERIODO_M1), \
              ETIQUETA_ESTADO_M1 = VALUES(ETIQUETA_ESTADO_M1)"
        ))
        .bind(periodo)
        .bind(anios_completos_hasta)
        .bind(tiene_parcial)
        .bind(&mejor_mes)
        .bind(&partial_label)
        .bind(&m_labels[0])
        .bind(&m_labels[1])
        .bind(&m_labels[2])
        .bind(&m_labels[3])
        .bind(&m_labels[4])
        .bind(&m_labels[5])
        .bind(rolling[0])
        .bind(rolling[1])
        .bind(rolling[2])
        .bind(rolling[3])
        .bind(rolling[4])
        .bind(rolling[5])
        .bind(&estado_m1)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_periodo_metadata upsert"),
            source: e,
        })?;

        Ok(())
    }

    /// Al abrir un nuevo periodo mensual, hereda los atributos comerciales/demográficos y teléfonos
    /// (`EDAD`, `SEXO`, `ESTADO_CIVIL`, `CEL1..CEL3`, `ORIGEN`, `MEJOR_REACCION`, `ULTIMA_GESTION`)
    /// del periodo inmediato anterior si existen. `ZONA` NO se hereda del mes previo: siempre se
    /// deriva mediante `LEFT JOIN` contra el catálogo oficial `asignaciones_departamentos_zonas`.
    async fn enrich_opening_commercial_fields_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        reports_db: &str,
        periodo: u32,
    ) -> Result<()> {
        let prev_period = previous_n_periods(periodo, 1)?[0];
        sqlx::query(&format!(
            "UPDATE `{reports_db}`.`asignaciones` cur \
             INNER JOIN `{reports_db}`.`asignaciones` prev \
                 ON prev.PERIODO = ? \
                AND prev.DOCUMENTO = cur.DOCUMENTO \
                AND COALESCE(prev.ENTIDAD, '') = COALESCE(cur.ENTIDAD, '') \
                AND COALESCE(prev.COSECHA, '') = COALESCE(cur.COSECHA, '') \
             SET cur.TIPO_MONTO = COALESCE(cur.TIPO_MONTO, prev.TIPO_MONTO), \
                 cur.R_KAPITAL = COALESCE(cur.R_KAPITAL, prev.R_KAPITAL), \
                 cur.EDAD = COALESCE(cur.EDAD, prev.EDAD), \
                 cur.SEXO = COALESCE(cur.SEXO, prev.SEXO), \
                 cur.ESTADO_CIVIL = COALESCE(cur.ESTADO_CIVIL, prev.ESTADO_CIVIL), \
                 cur.CEL1 = COALESCE(cur.CEL1, prev.CEL1), \
                 cur.CEL2 = COALESCE(cur.CEL2, prev.CEL2), \
                 cur.CEL3 = COALESCE(cur.CEL3, prev.CEL3), \
                 cur.ORIGEN = COALESCE(cur.ORIGEN, prev.ORIGEN), \
                 cur.MEJOR_REACCION = COALESCE(cur.MEJOR_REACCION, prev.MEJOR_REACCION), \
                 cur.ULTIMA_GESTION = COALESCE(cur.ULTIMA_GESTION, prev.ULTIMA_GESTION) \
             WHERE cur.PERIODO = ?"
        ))
        .bind(prev_period)
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones enrich commercial fields"),
            source: e,
        })?;
        Ok(())
    }

    /// Normaliza `DEPARTAMENTO` y deriva `ZONA` para el periodo activo dentro de la transacción:
    /// - Prioridad 1: `kp_gold.search_direcciones` (incluyendo regla `provincia = 'CALLAO'`).
    /// - Prioridad 2: `{replica_schema}.clientes_cuentas.dpto`.
    /// - Prioridad 3: `asignaciones.DEPARTAMENTO` actual si mapea a los 25 oficiales.
    /// - Deriva `ZONA` siempre por `LEFT JOIN` contra `asignaciones_departamentos_zonas`.
    async fn normalize_departamento_and_zona_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
    ) -> Result<()> {
        let has_catalog: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? \
               AND TABLE_NAME IN ('asignaciones_departamentos_zonas', 'asignaciones_departamentos_alias')",
        )
        .bind(reports_db)
        .fetch_one(&mut **tx)
        .await
        .unwrap_or(0);

        if has_catalog < 2 {
            return Ok(());
        }

        let has_gold_dir: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = 'kp_gold' AND TABLE_NAME = 'search_direcciones'",
        )
        .fetch_one(&mut **tx)
        .await
        .unwrap_or(0);

        for tmp in ["tmp_dz_docs", "tmp_dz_p1", "tmp_dz_p2"] {
            sqlx::query(&format!("DROP TEMPORARY TABLE IF EXISTS `{tmp}`"))
                .execute(&mut **tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("drop {tmp}"),
                    source: e,
                })?;
        }

        sqlx::query(&format!(
            "CREATE TEMPORARY TABLE `tmp_dz_docs` ENGINE=InnoDB AS \
             SELECT DISTINCT DOCUMENTO FROM `{reports_db}`.`asignaciones` \
             WHERE PERIODO = ? AND DOCUMENTO IS NOT NULL AND TRIM(DOCUMENTO) <> ''"
        ))
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.tmp_dz_docs"),
            source: e,
        })?;
        sqlx::query("ALTER TABLE `tmp_dz_docs` ADD PRIMARY KEY (DOCUMENTO)")
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "tmp_dz_docs pk".into(),
                source: e,
            })?;

        sqlx::query(
            "CREATE TEMPORARY TABLE `tmp_dz_p1` ( \
                 DOCUMENTO VARCHAR(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL, \
                 dpto_canon VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL, \
                 PRIMARY KEY (DOCUMENTO) \
             ) ENGINE=InnoDB",
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: "tmp_dz_p1 create".into(),
            source: e,
        })?;

        if has_gold_dir > 0 {
            sqlx::query(&format!(
                "INSERT INTO `tmp_dz_p1` (DOCUMENTO, dpto_canon) \
                 WITH ranked AS ( \
                     SELECT \
                         (sd.documento COLLATE utf8mb4_unicode_ci) AS doc, \
                         COALESCE( \
                             NULLIF(UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(sd.departamento, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' ')), ''), \
                             CASE WHEN UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(sd.provincia, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' ')) = 'CALLAO' THEN 'CALLAO' ELSE NULL END \
                         ) AS raw_dpto, \
                         ROW_NUMBER() OVER ( \
                             PARTITION BY (sd.documento COLLATE utf8mb4_unicode_ci) \
                             ORDER BY (sd.procedencia_anio IS NULL), sd.procedencia_anio DESC, (sd.updated_at IS NULL), sd.updated_at DESC, sd.address_id DESC \
                         ) AS rn \
                     FROM `kp_gold`.`search_direcciones` sd \
                     INNER JOIN `tmp_dz_docs` dp ON dp.DOCUMENTO = (sd.documento COLLATE utf8mb4_unicode_ci) \
                 ) \
                 SELECT r.doc, al.DEPARTAMENTO \
                 FROM ranked r \
                 INNER JOIN `{reports_db}`.`asignaciones_departamentos_alias` al \
                     ON al.ACTIVO = 1 AND al.ALIAS_NORM = r.raw_dpto \
                 INNER JOIN `{reports_db}`.`asignaciones_departamentos_zonas` dz \
                     ON dz.ACTIVO = 1 AND dz.DEPARTAMENTO = al.DEPARTAMENTO \
                 WHERE r.rn = 1 AND r.raw_dpto IS NOT NULL AND r.raw_dpto <> 'NULL'"
            ))
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.tmp_dz_p1 insert"),
                source: e,
            })?;
        }

        sqlx::query(&format!(
            "CREATE TEMPORARY TABLE `tmp_dz_p2` ENGINE=InnoDB AS \
             SELECT cc.numdoc AS DOCUMENTO, MIN(al.DEPARTAMENTO) AS dpto_canon \
             FROM `{replica_schema}`.`clientes_cuentas` cc \
             INNER JOIN `tmp_dz_docs` dp ON dp.DOCUMENTO = cc.numdoc \
             INNER JOIN `{reports_db}`.`asignaciones_departamentos_alias` al \
                 ON al.ACTIVO = 1 \
                AND al.ALIAS_NORM = UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(cc.dpto, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' ')) \
             INNER JOIN `{reports_db}`.`asignaciones_departamentos_zonas` dz \
                 ON dz.ACTIVO = 1 AND dz.DEPARTAMENTO = al.DEPARTAMENTO \
             WHERE cc.dpto IS NOT NULL AND UPPER(TRIM(cc.dpto)) NOT IN ('', 'NULL') \
             GROUP BY cc.numdoc"
        ))
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.tmp_dz_p2 create"),
            source: e,
        })?;
        sqlx::query("ALTER TABLE `tmp_dz_p2` ADD PRIMARY KEY (DOCUMENTO)")
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: "tmp_dz_p2 pk".into(),
                source: e,
            })?;

        sqlx::query(&format!(
            "UPDATE `{reports_db}`.`asignaciones` a \
             LEFT JOIN `tmp_dz_p1` p1 ON p1.DOCUMENTO = a.DOCUMENTO \
             LEFT JOIN `tmp_dz_p2` p2 ON p2.DOCUMENTO = a.DOCUMENTO \
             LEFT JOIN `{reports_db}`.`asignaciones_departamentos_alias` al3 \
                 ON al3.ACTIVO = 1 \
                AND al3.ALIAS_NORM = UPPER(REGEXP_REPLACE(TRIM(REPLACE(COALESCE(a.DEPARTAMENTO, ''), CONVERT(0xC2A0 USING utf8mb4), ' ')), '[[:space:]]+', ' ')) \
             LEFT JOIN `{reports_db}`.`asignaciones_departamentos_zonas` dz \
                 ON dz.ACTIVO = 1 \
                AND dz.DEPARTAMENTO = COALESCE(p1.dpto_canon, p2.dpto_canon, al3.DEPARTAMENTO) \
             SET a.DEPARTAMENTO = COALESCE(p1.dpto_canon, p2.dpto_canon, al3.DEPARTAMENTO), \
                 a.ZONA = dz.ZONA \
             WHERE a.PERIODO = ? \
               AND ( \
                   NOT (a.DEPARTAMENTO <=> COALESCE(p1.dpto_canon, p2.dpto_canon, al3.DEPARTAMENTO)) \
                   OR NOT (a.ZONA <=> dz.ZONA) \
               )"
        ))
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones normalize departamento/zona"),
            source: e,
        })?;

        for tmp in ["tmp_dz_docs", "tmp_dz_p1", "tmp_dz_p2"] {
            let _ = sqlx::query(&format!("DROP TEMPORARY TABLE IF EXISTS `{tmp}`"))
                .execute(&mut **tx)
                .await;
        }

        Ok(())
    }

    /// Sincroniza la fuente mensual normalizada `asignaciones_gestiones_mensuales` para `periodo`
    /// con `PERIODO_GESTION = mes_anterior`, integrando la fuente productiva real de
    /// `kpinvest_konnexia` (`gestiones` con jerarquía comercial productiva y/o
    /// `rpt_gestiones_telefonos`), y usando únicamente columnas históricas físicas (`202610`/`202611`)
    /// cuando no exista información en `kpinvest_konnexia`.
    async fn sync_monthly_gestiones_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        reports_db: &str,
        periodo: u32,
        read_only_asignaciones: bool,
    ) -> Result<()> {
        let has_gm: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones_gestiones_mensuales'",
        )
        .bind(reports_db)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_gestiones_mensuales check"),
            source: e,
        })?;
        if has_gm == 0 {
            return Ok(());
        }

        let prev_period = previous_n_periods(periodo, 1)?[0];
        let mes_ant_expr = match prev_period {
            202611 => "NULLIF(TRIM(a.MEJOR_GESTION_NOVIEMBRE), '')",
            202610 => "NULLIF(TRIM(a.MEJOR_GESTION_OCTUBRE), '')",
            _ => "NULL",
        };
        sqlx::query(&format!(
            "INSERT INTO `{reports_db}`.`asignaciones_gestiones_mensuales` \
             (PERIODO, REPORTE_ID, PERIODO_GESTION, MEJOR_REACCION, ULTIMA_GESTION, MEJOR_GESTION_MES_ANT) \
             SELECT a.PERIODO, a.ID, ?, \
                    NULLIF(TRIM(a.MEJOR_REACCION), ''), \
                    NULLIF(TRIM(a.ULTIMA_GESTION), ''), \
                    {mes_ant_expr} \
             FROM `{reports_db}`.`asignaciones` a \
             WHERE a.PERIODO = ? \
             ON DUPLICATE KEY UPDATE \
               PERIODO_GESTION = VALUES(PERIODO_GESTION), \
               MEJOR_REACCION = COALESCE(VALUES(MEJOR_REACCION), `{reports_db}`.`asignaciones_gestiones_mensuales`.MEJOR_REACCION), \
               ULTIMA_GESTION = COALESCE(VALUES(ULTIMA_GESTION), `{reports_db}`.`asignaciones_gestiones_mensuales`.ULTIMA_GESTION), \
               MEJOR_GESTION_MES_ANT = COALESCE(`{reports_db}`.`asignaciones_gestiones_mensuales`.MEJOR_GESTION_MES_ANT, VALUES(MEJOR_GESTION_MES_ANT))"
        ))
        .bind(prev_period)
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_gestiones_mensuales upsert"),
            source: e,
        })?;

        let konnexia_db = std::env::var("KP_SYNC_KONNEXIA_DB")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "kpinvest_konnexia".to_string());

        let has_konnexia_gestiones: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'gestiones'",
        )
        .bind(&konnexia_db)
        .fetch_one(&mut **tx)
        .await
        .unwrap_or(0);

        if has_konnexia_gestiones > 0 {
            let period_start = NaiveDate::from_ymd_opt((periodo / 100) as i32, periodo % 100, 1)
                .ok_or(ReportError::InvalidPeriod(periodo))?;
            let prev_start =
                NaiveDate::from_ymd_opt((prev_period / 100) as i32, prev_period % 100, 1)
                    .ok_or(ReportError::InvalidPeriod(prev_period))?;

            let g_rows = sqlx::query(&format!(
                "SELECT a.ID AS reporte_id, g.id AS gestion_id, \
                        TRIM(g.tipificacion) AS tipificacion, g.fecha_gestion \
                 FROM `{reports_db}`.`asignaciones` a \
                 INNER JOIN `{konnexia_db}`.`gestiones` g \
                     ON g.documento COLLATE utf8mb4_unicode_ci = a.DOCUMENTO COLLATE utf8mb4_unicode_ci \
                 WHERE a.PERIODO = ? \
                   AND g.fecha_gestion < ? \
                   AND g.tipificacion IS NOT NULL AND TRIM(g.tipificacion) <> ''"
            ))
            .bind(periodo)
            .bind(period_start)
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{konnexia_db}.gestiones monthly read"),
                source: e,
            })?;

            struct GestionAgg {
                best_hist: Option<(u16, chrono::NaiveDateTime, u64, String)>,
                last_hist: Option<(chrono::NaiveDateTime, u64, String)>,
                best_prev_month: Option<(u16, chrono::NaiveDateTime, u64, String)>,
            }
            let mut by_rep: HashMap<u64, GestionAgg> = HashMap::new();
            let prev_start_dt = prev_start.and_hms_opt(0, 0, 0).unwrap();

            for r in g_rows {
                let rid: u64 = r.get("reporte_id");
                let gid: u64 = r.get("gestion_id");
                let tip: String = r.get("tipificacion");
                let dt: chrono::NaiveDateTime = r.get("fecha_gestion");
                let rank = tipificacion_priority_rank(&tip);

                let agg = by_rep.entry(rid).or_insert(GestionAgg {
                    best_hist: None,
                    last_hist: None,
                    best_prev_month: None,
                });

                let better = |cur: &Option<(u16, chrono::NaiveDateTime, u64, String)>| -> bool {
                    match cur {
                        None => true,
                        Some((cr, cdt, cgid, _)) => {
                            rank < *cr
                                || (rank == *cr && (dt > *cdt || (dt == *cdt && gid > *cgid)))
                        }
                    }
                };

                if better(&agg.best_hist) {
                    agg.best_hist = Some((rank, dt, gid, tip.clone()));
                }
                let newer = match &agg.last_hist {
                    None => true,
                    Some((cdt, cgid, _)) => dt > *cdt || (dt == *cdt && gid > *cgid),
                };
                if newer {
                    agg.last_hist = Some((dt, gid, tip.clone()));
                }
                if dt >= prev_start_dt && better(&agg.best_prev_month) {
                    agg.best_prev_month = Some((rank, dt, gid, tip));
                }
            }

            for (rid, agg) in by_rep {
                let best_h = agg.best_hist.map(|(_, _, _, t)| t);
                let last_h = agg.last_hist.map(|(_, _, t)| t);
                let best_m = agg.best_prev_month.map(|(_, _, _, t)| t);
                sqlx::query(&format!(
                    "UPDATE `{reports_db}`.`asignaciones_gestiones_mensuales` \
                     SET MEJOR_REACCION = COALESCE(?, MEJOR_REACCION), \
                         ULTIMA_GESTION = COALESCE(?, ULTIMA_GESTION), \
                         MEJOR_GESTION_MES_ANT = COALESCE(?, MEJOR_GESTION_MES_ANT) \
                     WHERE PERIODO = ? AND REPORTE_ID = ?"
                ))
                .bind(&best_h)
                .bind(&last_h)
                .bind(&best_m)
                .bind(periodo)
                .bind(rid)
                .execute(&mut **tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!(
                        "{reports_db}.asignaciones_gestiones_mensuales update konnexia"
                    ),
                    source: e,
                })?;

                if !read_only_asignaciones {
                    sqlx::query(&format!(
                        "UPDATE `{reports_db}`.`asignaciones` \
                         SET MEJOR_REACCION = COALESCE(?, MEJOR_REACCION), \
                             ULTIMA_GESTION = COALESCE(?, ULTIMA_GESTION) \
                         WHERE PERIODO = ? AND ID = ?"
                    ))
                    .bind(&best_h)
                    .bind(&last_h)
                    .bind(periodo)
                    .bind(rid)
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones sync konnexia gestiones"),
                        source: e,
                    })?;
                }
            }
        }

        let has_rpt_gt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'rpt_gestiones_telefonos'",
        )
        .bind(&konnexia_db)
        .fetch_one(&mut **tx)
        .await
        .unwrap_or(0);

        if has_rpt_gt > 0 {
            sqlx::query(&format!(
                "UPDATE `{reports_db}`.`asignaciones_gestiones_mensuales` gm \
                 INNER JOIN `{reports_db}`.`asignaciones` a \
                     ON a.PERIODO = gm.PERIODO AND a.ID = gm.REPORTE_ID \
                 INNER JOIN `{konnexia_db}`.`rpt_gestiones_telefonos` r \
                     ON r.Documento COLLATE utf8mb4_unicode_ci = a.DOCUMENTO COLLATE utf8mb4_unicode_ci \
                 SET gm.MEJOR_REACCION = COALESCE(gm.MEJOR_REACCION, NULLIF(TRIM(r.Mejor_Resultado_12_Meses), '')), \
                     gm.ULTIMA_GESTION = COALESCE(gm.ULTIMA_GESTION, NULLIF(TRIM(r.Resultado_Mensual), '')), \
                     gm.MEJOR_GESTION_MES_ANT = COALESCE(gm.MEJOR_GESTION_MES_ANT, NULLIF(TRIM(r.Resultado_Mensual), '')) \
                 WHERE gm.PERIODO = ?"
            ))
            .bind(periodo)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones_gestiones_mensuales update rpt_gt"),
                source: e,
            })?;

            if !read_only_asignaciones {
                sqlx::query(&format!(
                    "UPDATE `{reports_db}`.`asignaciones` a \
                     INNER JOIN `{konnexia_db}`.`rpt_gestiones_telefonos` r \
                         ON r.Documento COLLATE utf8mb4_unicode_ci = a.DOCUMENTO COLLATE utf8mb4_unicode_ci \
                     SET a.CEL1 = COALESCE(NULLIF(TRIM(a.CEL1), ''), NULLIF(TRIM(r.Telefono1), '')), \
                         a.CEL2 = COALESCE(NULLIF(TRIM(a.CEL2), ''), NULLIF(TRIM(r.Telefono2), '')), \
                         a.CEL3 = COALESCE(NULLIF(TRIM(a.CEL3), ''), NULLIF(TRIM(r.Telefono3), '')), \
                         a.MEJOR_REACCION = COALESCE(NULLIF(TRIM(a.MEJOR_REACCION), ''), NULLIF(TRIM(r.Mejor_Resultado_12_Meses), '')), \
                         a.ULTIMA_GESTION = COALESCE(NULLIF(TRIM(a.ULTIMA_GESTION), ''), NULLIF(TRIM(r.Resultado_Mensual), '')) \
                     WHERE a.PERIODO = ?"
                ))
                .bind(periodo)
                .execute(&mut **tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones enrich konnexia telefonos"),
                    source: e,
                })?;
            }
        }

        Ok(())
    }

    async fn sync_powerquery_payment_summary_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        reports_db: &str,
        periodo: u32,
        agg_hist: &BTreeMap<(u64, u32), Decimal>,
    ) -> Result<()> {
        let has_pq_tbls: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ('asignaciones_pagos_resumen_pq', 'asignaciones_pagos_anuales_pq')",
        )
        .bind(reports_db)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_*_pq check"),
            source: e,
        })?;
        if has_pq_tbls < 2 {
            return Ok(());
        }

        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_pagos_anuales_pq` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_anuales_pq delete"),
            source: e,
        })?;

        sqlx::query(&format!(
            "DELETE FROM `{reports_db}`.`asignaciones_pagos_resumen_pq` WHERE PERIODO = ?"
        ))
        .bind(periodo)
        .execute(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_resumen_pq delete"),
            source: e,
        })?;

        Self::upsert_powerquery_payment_buckets_tx(tx, reports_db, periodo, agg_hist).await
    }

    /// Calcula e inserta/actualiza los buckets normalizados anuales (`asignaciones_pagos_anuales_pq`)
    /// y el resumen de ventana móvil (`asignaciones_pagos_resumen_pq`) a partir de `build_payment_columns_layout(periodo)`.
    /// Garantiza que `SUM(anuales + parcial + M6..M1) == ACUM_PAGO` para cualquier año (2026, 2027, 2028+),
    /// sin mezclar nunca años distintos dentro de `ACUM_PARCIAL_VENTANA`.
    async fn upsert_powerquery_payment_buckets_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        reports_db: &str,
        periodo: u32,
        agg_hist: &BTreeMap<(u64, u32), Decimal>,
    ) -> Result<()> {
        let pay_cols = build_payment_columns_layout(periodo)?;
        let rolling = previous_n_periods(periodo, 6)?;
        let estado_m1 = format_month_abbr(rolling[5])?;

        #[derive(Default)]
        struct PqSummaryRow {
            acum_anios_completos: Decimal,
            acum_parcial_ventana: Decimal,
            m: [Decimal; 6],
            total: Decimal,
        }

        let mut summary_by_rep: BTreeMap<u64, PqSummaryRow> = BTreeMap::new();
        let mut annual_rows: BTreeMap<(u64, u16), (String, i8, Decimal)> = BTreeMap::new();

        for ((rep_id, per_pago), monto) in agg_hist {
            if *per_pago >= periodo {
                continue;
            }
            let entry = summary_by_rep.entry(*rep_id).or_default();
            for col in &pay_cols {
                if col.matches_period(*per_pago) {
                    match col.kind {
                        PaymentColumnKind::FullYear(year) => {
                            entry.acum_anios_completos += *monto;
                            entry.total += *monto;
                            annual_rows
                                .entry((*rep_id, year as u16))
                                .and_modify(|(_, _, m)| *m += *monto)
                                .or_insert((col.header.clone(), 0, *monto));
                        }
                        PaymentColumnKind::PartialYear { year, .. } => {
                            entry.acum_parcial_ventana += *monto;
                            entry.total += *monto;
                            annual_rows
                                .entry((*rep_id, year as u16))
                                .and_modify(|(_, _, m)| *m += *monto)
                                .or_insert((col.header.clone(), 1, *monto));
                        }
                        PaymentColumnKind::SingleMonth(p) => {
                            if let Some(idx) = rolling.iter().position(|rp| *rp == p) {
                                entry.m[idx] += *monto;
                                entry.total += *monto;
                            }
                        }
                    }
                    break;
                }
            }
        }

        let upsert_annual_sql = format!(
            "INSERT INTO `{reports_db}`.`asignaciones_pagos_anuales_pq` \
             (PERIODO, REPORTE_ID, ANIO, ETIQUETA, ES_PARCIAL, MONTO) \
             VALUES (?, ?, ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE \
               ETIQUETA = VALUES(ETIQUETA), ES_PARCIAL = VALUES(ES_PARCIAL), MONTO = VALUES(MONTO)"
        );
        for ((rep_id, anio), (etiqueta, es_parcial, monto)) in annual_rows {
            sqlx::query(&upsert_annual_sql)
                .bind(periodo)
                .bind(rep_id)
                .bind(anio)
                .bind(&etiqueta)
                .bind(es_parcial)
                .bind(monto)
                .execute(&mut **tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_pagos_anuales_pq upsert"),
                    source: e,
                })?;
        }

        let upsert_summary_sql = format!(
            "INSERT INTO `{reports_db}`.`asignaciones_pagos_resumen_pq` \
             (PERIODO, REPORTE_ID, ACUM_ANIOS_COMPLETOS, ACUM_PARCIAL_VENTANA, \
              PAG_M6, PAG_M5, PAG_M4, PAG_M3, PAG_M2, PAG_M1, ACUM_PAGO, ETIQUETA_ESTADO_M1) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE \
               ACUM_ANIOS_COMPLETOS = VALUES(ACUM_ANIOS_COMPLETOS), \
               ACUM_PARCIAL_VENTANA = VALUES(ACUM_PARCIAL_VENTANA), \
               PAG_M6 = VALUES(PAG_M6), PAG_M5 = VALUES(PAG_M5), PAG_M4 = VALUES(PAG_M4), \
               PAG_M3 = VALUES(PAG_M3), PAG_M2 = VALUES(PAG_M2), PAG_M1 = VALUES(PAG_M1), \
               ACUM_PAGO = VALUES(ACUM_PAGO), ETIQUETA_ESTADO_M1 = VALUES(ETIQUETA_ESTADO_M1)"
        );
        for (rep_id, row) in summary_by_rep {
            sqlx::query(&upsert_summary_sql)
                .bind(periodo)
                .bind(rep_id)
                .bind(row.acum_anios_completos)
                .bind(row.acum_parcial_ventana)
                .bind(row.m[0])
                .bind(row.m[1])
                .bind(row.m[2])
                .bind(row.m[3])
                .bind(row.m[4])
                .bind(row.m[5])
                .bind(row.total)
                .bind(&estado_m1)
                .execute(&mut **tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_pagos_resumen_pq upsert"),
                    source: e,
                })?;
        }

        Ok(())
    }

    /// Actualización incremental de pagos provenientes del CDC (`pagos` INSERT/UPDATE/DELETE)
    /// únicamente para los `numdoc` afectados del periodo vigente, sin recalcular toda la cartera.
    /// Actualiza atómicamente: `asignaciones_pagos_vinculados`, `asignaciones_pagos_historicos`,
    /// `asignaciones_pagos_anuales_pq`, `asignaciones_pagos_resumen_pq`, `ACUM_PAGO`, `ESTADO_PAGO`,
    /// `SITUACION` y `MC`. Respeta `pagos.id` único y pagos tardíos de meses anteriores una sola vez.
    pub async fn refresh_incremental_payments(
        target_pool: &MySqlPool,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
        active_period_lima: u32,
        affected_numdocs: &[String],
    ) -> Result<u64> {
        use sqlx::Connection;
        if !PeriodManager::is_valid_yyyymm(periodo) {
            return Err(ReportError::InvalidPeriod(periodo).into());
        }
        if PeriodManager::is_historical(periodo, active_period_lima) {
            return Err(ReportError::HistoricalPeriodBlocked {
                period: periodo,
                current_period: active_period_lima,
            }
            .into());
        }
        let docs: Vec<String> = affected_numdocs
            .iter()
            .map(|d| d.trim().to_string())
            .filter(|d| !d.is_empty())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        if docs.is_empty() {
            return Ok(0);
        }

        let mut lock_conn =
            target_pool
                .acquire()
                .await
                .map_err(|e| DatabaseError::ConnectionFailed {
                    target: format!("{reports_db} (lock incremental pagos)"),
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
                "Bloqueo cooperativo '{}' ocupado",
                ASIGNACIONES_COOPERATIVE_LOCK
            ))
            .into());
        }

        let res = async {
            let mut tx = lock_conn.begin().await.map_err(|e| DatabaseError::TransactionError {
                target: format!("{reports_db} incremental pagos tx"),
                source: e,
            })?;

            let mc_rows = sqlx::query(&format!(
                "SELECT SITUACION, MC FROM `{reports_db}`.`asignaciones_catalogo_mc` WHERE ACTIVO = 1"
            ))
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones_catalogo_mc read"),
                source: e,
            })?;
            let mut mc_catalog: HashMap<String, CategoriaMc> = HashMap::new();
            for r in mc_rows {
                let sit: String = r.get("SITUACION");
                let mc_s: String = r.get("MC");
                if let Some(c) = CategoriaMc::parse(&mc_s) {
                    mc_catalog.insert(normalize_tipificacion(&sit), c);
                }
            }

            let cutoff = NaiveDate::from_ymd_opt((periodo / 100) as i32, periodo % 100, 1)
                .ok_or(ReportError::InvalidPeriod(periodo))?;
            let breached_map =
                Self::load_breached_promises_tx(&mut tx, replica_schema, reports_db, periodo)
                    .await?;
            let exclusions_table = PeriodManager::exclusions_table_name(periodo);

            let mut updated_reportes: u64 = 0;

            for doc in &docs {
                let rep_rows = sqlx::query(&format!(
                    "SELECT ID, COALESCE(ENTIDAD, '') AS ENTIDAD, COALESCE(COSECHA, '') AS COSECHA, \
                            MEJOR_REACCION, SITUACION \
                     FROM `{reports_db}`.`asignaciones` \
                     WHERE PERIODO = ? AND DOCUMENTO = ?"
                ))
                .bind(periodo)
                .bind(doc)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones doc read"),
                    source: e,
                })?;

                if rep_rows.is_empty() {
                    continue;
                }

                let rep_ids: Vec<u64> = rep_rows.iter().map(|r| r.get("ID")).collect();
                let is_excluded_doc: i64 = sqlx::query_scalar(&format!(
                    "SELECT COUNT(*) FROM `{reports_db}`.`{exclusions_table}` \
                     WHERE PERIODO = ? AND DOCUMENTO = ?"
                ))
                .bind(periodo)
                .bind(doc)
                .fetch_one(&mut *tx)
                .await
                .unwrap_or(0);

                let ap_rows = sqlx::query(&format!(
                    "SELECT aca.reporte_id, aca.operacion, COALESCE(a.ENTIDAD, '') AS ent, COALESCE(a.COSECHA, '') AS cos \
                     FROM `{reports_db}`.`asignaciones_cuentas_apertura` aca \
                     INNER JOIN `{reports_db}`.`asignaciones` a ON a.ID = aca.reporte_id AND a.PERIODO = aca.periodo \
                     WHERE aca.periodo = ? AND aca.numdoc = ?"
                ))
                .bind(periodo)
                .bind(doc)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{reports_db}.asignaciones_cuentas_apertura doc read"),
                    source: e,
                })?;

                let mut by_op: HashMap<String, Vec<(u64, String, String)>> = HashMap::new();
                let mut all_cands: Vec<(u64, String, String)> = Vec::new();
                for r in ap_rows {
                    let rid: u64 = r.get("reporte_id");
                    let op: String = r.get("operacion");
                    let e = normalize_label(&r.get::<String, _>("ent"));
                    let c = normalize_label(&r.get::<String, _>("cos"));
                    if !op.trim().is_empty() {
                        by_op
                            .entry(op.trim().to_string())
                            .or_default()
                            .push((rid, e.clone(), c.clone()));
                    }
                    all_cands.push((rid, e, c));
                }

                for rid in &rep_ids {
                    for tbl in [
                        "asignaciones_pagos_vinculados",
                        "asignaciones_pagos_historicos",
                        "asignaciones_pagos_anuales_pq",
                        "asignaciones_pagos_resumen_pq",
                    ] {
                        sqlx::query(&format!(
                            "DELETE FROM `{reports_db}`.`{tbl}` WHERE PERIODO = ? AND REPORTE_ID = ?"
                        ))
                        .bind(periodo)
                        .bind(*rid)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!("{reports_db}.{tbl} doc delete"),
                            source: e,
                        })?;
                    }
                }

                let p_rows = sqlx::query(&format!(
                    "SELECT id, COALESCE(operacion, '') AS operacion, COALESCE(entidad, '') AS entidad, \
                            COALESCE(cosecha, '') AS cosecha, COALESCE(monto_pagado, 0.00) AS monto, fecha \
                     FROM `{replica_schema}`.`pagos` \
                     WHERE numdoc = ? AND fecha IS NOT NULL AND fecha < ? AND COALESCE(monto_pagado, 0) > 0 \
                     ORDER BY id ASC"
                ))
                .bind(doc)
                .bind(cutoff)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{replica_schema}.pagos doc read"),
                    source: e,
                })?;

                let mut agg_hist: BTreeMap<(u64, u32), Decimal> = BTreeMap::new();
                let mut rep_total: HashMap<u64, Decimal> = HashMap::new();
                let mut rep_max_per: HashMap<u64, (u32, NaiveDate)> = HashMap::new();

                for pr in p_rows {
                    let pago_id: u64 = pr.get("id");
                    let op: String = pr.get("operacion");
                    let ent_norm = normalize_label(&pr.get::<String, _>("entidad"));
                    let cos_norm = normalize_label(&pr.get::<String, _>("cosecha"));
                    let monto: Decimal = pr.get("monto");
                    let fecha: NaiveDate = pr.get("fecha");
                    let per_pago: u32 = (fecha.year() as u32) * 100 + fecha.month();

                    let raw_cands = if !op.trim().is_empty() {
                        by_op.get(op.trim()).cloned().unwrap_or_default()
                    } else {
                        all_cands.clone()
                    };
                    let mut matched: Vec<u64> = raw_cands
                        .into_iter()
                        .filter(|(_, e, c)| {
                            (ent_norm.is_empty() || e.is_empty() || *e == ent_norm)
                                && (cos_norm.is_empty() || c.is_empty() || *c == cos_norm)
                        })
                        .map(|(id, _, _)| id)
                        .collect();
                    matched.sort_unstable();
                    matched.dedup();

                    let (rep_opt, estado, detalle) = if matched.len() == 1 {
                        let rid = matched[0];
                        *agg_hist.entry((rid, per_pago)).or_insert(Decimal::ZERO) += monto;
                        *rep_total.entry(rid).or_insert(Decimal::ZERO) += monto;
                        rep_max_per
                            .entry(rid)
                            .and_modify(|(mp, md)| {
                                if fecha > *md {
                                    *mp = per_pago;
                                    *md = fecha;
                                }
                            })
                            .or_insert((per_pago, fecha));
                        (Some(rid), "VINCULADO", None)
                    } else if matched.len() > 1 {
                        (None, "AMBIGUO", Some(format!("Múltiples candidatos: {:?}", matched)))
                    } else if is_excluded_doc > 0 {
                        (None, "CARTERA_EXCLUIDA", Some("Documento excluido".into()))
                    } else {
                        (None, "SIN_CORRESPONDENCIA", Some("Sin cuenta en apertura".into()))
                    };

                    sqlx::query(&format!(
                        "INSERT INTO `{reports_db}`.`asignaciones_pagos_vinculados` \
                         (PERIODO, PAGO_ID, REPORTE_ID, PERIODO_PAGO, FECHA_PAGO, MONTO, ESTADO_VINCULO, DETALLE) \
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?) \
                         ON DUPLICATE KEY UPDATE \
                           REPORTE_ID = VALUES(REPORTE_ID), PERIODO_PAGO = VALUES(PERIODO_PAGO), \
                           FECHA_PAGO = VALUES(FECHA_PAGO), MONTO = VALUES(MONTO), \
                           ESTADO_VINCULO = VALUES(ESTADO_VINCULO), DETALLE = VALUES(DETALLE)"
                    ))
                    .bind(periodo)
                    .bind(pago_id)
                    .bind(rep_opt)
                    .bind(per_pago)
                    .bind(fecha)
                    .bind(monto)
                    .bind(estado)
                    .bind(&detalle)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones_pagos_vinculados doc upsert"),
                        source: e,
                    })?;
                }

                for ((rid, per_pago), monto) in &agg_hist {
                    sqlx::query(&format!(
                        "INSERT INTO `{reports_db}`.`asignaciones_pagos_historicos` \
                         (PERIODO, REPORTE_ID, PERIODO_PAGO, MONTO) VALUES (?, ?, ?, ?)"
                    ))
                    .bind(periodo)
                    .bind(*rid)
                    .bind(*per_pago)
                    .bind(*monto)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones_pagos_historicos doc insert"),
                        source: e,
                    })?;
                }

                Self::upsert_powerquery_payment_buckets_tx(&mut tx, reports_db, periodo, &agg_hist)
                    .await?;

                for rr in rep_rows {
                    let rid: u64 = rr.get("ID");
                    let mr: Option<String> = rr.try_get("MEJOR_REACCION").ok().flatten();
                    let cur_sit: Option<String> = rr.try_get("SITUACION").ok().flatten();
                    let total_m = rep_total.get(&rid).copied().unwrap_or(Decimal::ZERO);
                    let max_p = rep_max_per.get(&rid).map(|(p, _)| *p);
                    let estado_pago = format_estado_pago(periodo, max_p)?;
                    let fallback_sit = cur_sit.as_deref().filter(|s| {
                        let up = normalize_label(s);
                        up != "VIENEN PAGANDO" && !up.starts_with("DEJARON DE PAGAR")
                    });
                    let (sit_final, mc_opt, _) = classify_effective_situacion(
                        periodo,
                        max_p,
                        breached_map.get(&rid).copied(),
                        mr.as_deref(),
                        fallback_sit,
                        &mc_catalog,
                    )?;
                    let mc_str = mc_opt.map(|c| c.as_str().to_string());
                    sqlx::query(&format!(
                        "UPDATE `{reports_db}`.`asignaciones` \
                         SET ACUM_PAGO = ?, ESTADO_PAGO = ?, SITUACION = ?, MC = ? \
                         WHERE ID = ? AND PERIODO = ?"
                    ))
                    .bind(total_m)
                    .bind(&estado_pago)
                    .bind(&sit_final)
                    .bind(&mc_str)
                    .bind(rid)
                    .bind(periodo)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones incremental pago update"),
                        source: e,
                    })?;
                    updated_reportes += 1;
                }
            }

            tx.commit().await.map_err(|e| DatabaseError::TransactionError {
                target: format!("{reports_db} incremental pagos commit"),
                source: e,
            })?;
            Ok(updated_reportes)
        }
        .await;

        let _ = sqlx::query("SELECT RELEASE_LOCK(?)")
            .bind(ASIGNACIONES_COOPERATIVE_LOCK)
            .fetch_one(&mut *lock_conn)
            .await;

        res
    }

    /// Genera metadatos y estructuras auxiliares de Power Query para un periodo histórico
    /// publicado (p. ej. noviembre 2026 = `202611`) **SIN modificar ningún registro de `asignaciones`**.
    ///
    /// Si `asignaciones_pagos_historicos` aún no contiene información normalizada para ese periodo,
    /// recupera los acumulados directamente desde las columnas físicas originales de la fotografía
    /// (`ACUM_2019..ACUM_2025`, `PAG_ENE26..PAG_OCT26`, filtrando estrictamente `< historical_periodo`)
    /// sin modificar `asignaciones` ni inventar pagos, y verifica que `SUM(visibles) == ACUM_PAGO`.
    pub async fn backfill_historical_powerquery_metadata(
        target_pool: &MySqlPool,
        replica_schema: &str,
        reports_db: &str,
        historical_periodo: u32,
        is_dry_run: bool,
    ) -> Result<HistoricalPqBackfillSummary> {
        if !PeriodManager::is_valid_yyyymm(historical_periodo) {
            return Err(ReportError::InvalidPeriod(historical_periodo).into());
        }

        let mut tx = target_pool
            .begin()
            .await
            .map_err(|e| DatabaseError::TransactionError {
                target: format!("{reports_db} historical pq backfill tx"),
                source: e,
            })?;

        let count_hist: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM `{reports_db}`.`asignaciones` WHERE PERIODO = ?"
        ))
        .bind(historical_periodo)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones historical count"),
            source: e,
        })?;

        if count_hist == 0 {
            tx.rollback().await.ok();
            return Ok(HistoricalPqBackfillSummary {
                periodo: historical_periodo,
                dry_run: is_dry_run,
                registros: 0,
                pagos_desde_historicos: 0,
                pagos_desde_fotografia_fisica: 0,
                suma_visibles: Decimal::ZERO,
                suma_acum_pago_historico: Decimal::ZERO,
                conciliado: true,
            });
        }

        Self::sync_powerquery_cosechas_and_metadata_tx(
            &mut tx,
            replica_schema,
            reports_db,
            historical_periodo,
        )
        .await?;

        Self::sync_monthly_gestiones_tx(&mut tx, reports_db, historical_periodo, true).await?;

        let hist_rows = sqlx::query(&format!(
            "SELECT REPORTE_ID, PERIODO_PAGO, MONTO \
             FROM `{reports_db}`.`asignaciones_pagos_historicos` \
             WHERE PERIODO = ?"
        ))
        .bind(historical_periodo)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_historicos historical read"),
            source: e,
        })?;

        let mut agg_hist: BTreeMap<(u64, u32), Decimal> = BTreeMap::new();
        let mut pagos_desde_historicos: u64 = 0;
        let mut pagos_desde_fotografia_fisica: u64 = 0;

        if !hist_rows.is_empty() {
            for r in hist_rows {
                let rid: u64 = r.get("REPORTE_ID");
                let pp: u32 = r
                    .try_get::<i32, _>("PERIODO_PAGO")
                    .map(|v| v as u32)
                    .or_else(|_| r.try_get::<u32, _>("PERIODO_PAGO"))
                    .unwrap_or(0);
                let m: Decimal = r.get("MONTO");
                if pp < historical_periodo {
                    *agg_hist.entry((rid, pp)).or_insert(Decimal::ZERO) += m;
                    pagos_desde_historicos += 1;
                }
            }
        } else {
            let all_cols: Vec<String> = sqlx::query_scalar(
                "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones'",
            )
            .bind(reports_db)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones columns inspect"),
                source: e,
            })?;

            let phys_cols: Vec<(String, u32)> = all_cols
                .into_iter()
                .filter_map(|c| {
                    let pp = parse_physical_payment_column(&c)?;
                    if pp < historical_periodo {
                        Some((c, pp))
                    } else {
                        None
                    }
                })
                .collect();

            if !phys_cols.is_empty() {
                let col_select = phys_cols
                    .iter()
                    .map(|(c, _)| format!("COALESCE(`{c}`, 0.00) AS `{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut last_id: u64 = 0;
                loop {
                    let batch = sqlx::query(&format!(
                        "SELECT ID, {col_select} \
                         FROM `{reports_db}`.`asignaciones` \
                         WHERE PERIODO = ? AND ID > ? \
                         ORDER BY ID ASC LIMIT 5000"
                    ))
                    .bind(historical_periodo)
                    .bind(last_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(|e| DatabaseError::QueryFailed {
                        target: format!("{reports_db}.asignaciones historical physical read"),
                        source: e,
                    })?;

                    if batch.is_empty() {
                        break;
                    }
                    last_id = batch.last().unwrap().get("ID");
                    for r in batch {
                        let rid: u64 = r.get("ID");
                        for (c_name, pp) in &phys_cols {
                            let val: Decimal = r.try_get(c_name.as_str()).unwrap_or(Decimal::ZERO);
                            if !val.is_zero() {
                                *agg_hist.entry((rid, *pp)).or_insert(Decimal::ZERO) += val;
                                pagos_desde_fotografia_fisica += 1;
                            }
                        }
                    }
                }
            }
        }

        Self::sync_powerquery_payment_summary_tx(
            &mut tx,
            reports_db,
            historical_periodo,
            &agg_hist,
        )
        .await?;

        let suma_visibles: Decimal = sqlx::query_scalar(&format!(
            "SELECT COALESCE(SUM(ACUM_ANIOS_COMPLETOS + ACUM_PARCIAL_VENTANA + PAG_M6 + PAG_M5 + PAG_M4 + PAG_M3 + PAG_M2 + PAG_M1), 0.00) \
             FROM `{reports_db}`.`asignaciones_pagos_resumen_pq` WHERE PERIODO = ?"
        ))
        .bind(historical_periodo)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones_pagos_resumen_pq hist sum"),
            source: e,
        })?;

        let suma_acum_pago_historico: Decimal = sqlx::query_scalar(&format!(
            "SELECT COALESCE(SUM(ACUM_PAGO), 0.00) \
             FROM `{reports_db}`.`asignaciones` WHERE PERIODO = ?"
        ))
        .bind(historical_periodo)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones hist acum_pago sum"),
            source: e,
        })?;

        let conciliado = suma_visibles == suma_acum_pago_historico;

        if is_dry_run {
            tx.rollback()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{reports_db} historical pq backfill dry_run rollback"),
                    source: e,
                })?;
        } else {
            tx.commit()
                .await
                .map_err(|e| DatabaseError::TransactionError {
                    target: format!("{reports_db} historical pq backfill commit"),
                    source: e,
                })?;
        }

        Ok(HistoricalPqBackfillSummary {
            periodo: historical_periodo,
            dry_run: is_dry_run,
            registros: count_hist as u64,
            pagos_desde_historicos,
            pagos_desde_fotografia_fisica,
            suma_visibles,
            suma_acum_pago_historico,
            conciliado,
        })
    }

    /// Carga el periodo máximo (`YYYYMM < periodo`) de promesas aprobadas incumplidas por `reporte_id`,
    /// enlazando mediante `promesa_operaciones` o `FIND_IN_SET` sobre `asignaciones_cuentas_apertura`.
    /// Nunca considera incumplida una promesa con fecha futura (`>= primer día de periodo`).
    async fn load_breached_promises_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
    ) -> Result<HashMap<u64, u32>> {
        let cutoff = NaiveDate::from_ymd_opt((periodo / 100) as i32, periodo % 100, 1)
            .ok_or(ReportError::InvalidPeriod(periodo))?;

        let has_promesas: i64 = sqlx::query(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'promesas_pago'",
        )
        .bind(replica_schema)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{replica_schema}.promesas_pago exists"),
            source: e,
        })?
        .get(0);

        if has_promesas == 0 {
            return Ok(HashMap::new());
        }

        let rows = sqlx::query(&format!(
            "SELECT aca.reporte_id, \
                    MAX(YEAR(COALESCE(p.fecha_pago, p.fecha_promesa)) * 100 + MONTH(COALESCE(p.fecha_pago, p.fecha_promesa))) AS max_bp \
             FROM `{reports_db}`.`asignaciones_cuentas_apertura` aca \
             INNER JOIN `{replica_schema}`.`promesas_pago` p \
                 ON p.numdoc = aca.numdoc \
             LEFT JOIN `{replica_schema}`.`promesa_operaciones` po \
                 ON po.promesa_id = p.id \
             WHERE aca.periodo = ? \
               AND LOWER(TRIM(COALESCE(p.workflow_estado, ''))) = 'aprobada' \
               AND LOWER(TRIM(COALESCE(p.estado, ''))) NOT IN ('cumplida', 'pagada', 'vigente') \
               AND COALESCE(p.fecha_pago, p.fecha_promesa) < ? \
               AND ( \
                   (po.operacion IS NOT NULL AND po.operacion = aca.operacion) \
                   OR (po.operacion IS NULL AND p.operacion IS NOT NULL AND FIND_IN_SET(aca.operacion, REPLACE(p.operacion, ' ', '')) > 0) \
               ) \
             GROUP BY aca.reporte_id"
        ))
        .bind(periodo)
        .bind(cutoff)
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{replica_schema}.promesas_pago breached query"),
            source: e,
        })?;

        let mut map = HashMap::with_capacity(rows.len());
        for r in rows {
            let rid: u64 = r.get("reporte_id");
            let max_bp: Option<u32> = r
                .try_get::<Option<i64>, _>("max_bp")
                .ok()
                .flatten()
                .map(|v| v as u32)
                .or_else(|| r.try_get::<Option<u32>, _>("max_bp").ok().flatten());
            if let Some(bp) = max_bp {
                map.insert(rid, bp);
            }
        }
        Ok(map)
    }
}
