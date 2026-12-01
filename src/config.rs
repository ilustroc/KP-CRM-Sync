use crate::domain::table::CrmTable;
use crate::error::{ConfigError, Result};
use crate::reports::period::PeriodManager;
use std::fmt;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcProtocol {
    LegacyV2,
    V3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportMode {
    Full,
    Incremental,
}

#[derive(Clone)]
pub struct AppConfig {
    pub protocol: CdcProtocol,
    pub environment: String,
    pub allow_apply: bool,
    pub log_format: String,
    pub periodo_activo: u32,
    pub enabled_periods: Vec<u32>,
    pub execute_reports: bool,

    pub source_url: String,
    pub source_max_connections: u32,
    pub source_min_connections: u32,
    pub source_timeout_secs: u64,

    pub target_url: String,
    pub target_schema: String,
    pub target_max_connections: u32,
    pub target_min_connections: u32,
    pub target_timeout_secs: u64,

    pub control_db: String,
    pub reports_db: String,
    pub authorized_source_dbs: Vec<String>,
    pub source_db_name: String,

    pub batch_size: usize,
    pub max_budget_secs: u64,
    pub retry_attempts: u32,
    pub retry_backoff_ms: u64,

    pub enabled_tables: Vec<String>,
}

impl fmt::Debug for AppConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppConfig")
            .field("protocol", &self.protocol)
            .field("environment", &self.environment)
            .field("allow_apply", &self.allow_apply)
            .field("log_format", &self.log_format)
            .field("periodo_activo", &self.periodo_activo)
            .field("enabled_periods", &self.enabled_periods)
            .field("execute_reports", &self.execute_reports)
            .field("source_url", &"[PROTECTED_SOURCE_URL]")
            .field("source_max_connections", &self.source_max_connections)
            .field("source_min_connections", &self.source_min_connections)
            .field("source_timeout_secs", &self.source_timeout_secs)
            .field("target_url", &"[PROTECTED_TARGET_URL]")
            .field("target_schema", &self.target_schema)
            .field("target_max_connections", &self.target_max_connections)
            .field("target_min_connections", &self.target_min_connections)
            .field("target_timeout_secs", &self.target_timeout_secs)
            .field("control_db", &self.control_db)
            .field("reports_db", &self.reports_db)
            .field("batch_size", &self.batch_size)
            .field("max_budget_secs", &self.max_budget_secs)
            .field("retry_attempts", &self.retry_attempts)
            .field("retry_backoff_ms", &self.retry_backoff_ms)
            .field("enabled_tables", &self.enabled_tables)
            .finish()
    }
}

impl AppConfig {
    pub fn load() -> Result<Self> {
        let _ = dotenvy::dotenv();

        let environment = get_env_or_default("KP_SYNC_ENVIRONMENT", "local");
        let allow_apply = get_env_or_default("KP_SYNC_ALLOW_APPLY", "false")
            .parse::<bool>()
            .unwrap_or(false);
        let log_format = get_env_or_default("KP_SYNC_LOG_FORMAT", "text");

        // Periodo activo: se calcula dinámicamente con America/Lima o se toma de variable
        let periodo_activo = match std::env::var("KP_SYNC_PERIODO_ACTIVO") {
            Ok(val) if !val.trim().is_empty() => {
                val.trim()
                    .parse::<u32>()
                    .map_err(|e| ConfigError::InvalidValue {
                        key: "KP_SYNC_PERIODO_ACTIVO".into(),
                        message: e.to_string(),
                    })?
            }
            _ => PeriodManager::current_period_lima(),
        };

        let enabled_periods: Vec<u32> = match std::env::var("KP_SYNC_ENABLED_PERIODS") {
            Ok(val) if !val.trim().is_empty() => val
                .split(',')
                .filter_map(|s| s.trim().parse::<u32>().ok())
                .collect(),
            _ => vec![periodo_activo],
        };

        let execute_reports = get_env_or_default("KP_SYNC_EXECUTE_REPORTS", "false")
            .parse::<bool>()
            .unwrap_or(false);

        let source_url = resolve_credential_or_env("KP_SYNC_SOURCE_URL")?;
        // Restricción VPS: origen máximo inicial 2 conexiones
        let source_max_connections = get_env_or_default("KP_SYNC_SOURCE_MAX_CONNECTIONS", "2")
            .parse::<u32>()
            .unwrap_or(2);
        let source_min_connections = get_env_or_default("KP_SYNC_SOURCE_MIN_CONNECTIONS", "1")
            .parse::<u32>()
            .unwrap_or(1);
        let source_timeout_secs = get_env_or_default("KP_SYNC_SOURCE_TIMEOUT_SECS", "30")
            .parse::<u64>()
            .unwrap_or(30);

        let target_url = resolve_credential_or_env("KP_SYNC_TARGET_URL")?;
        let target_schema = validate_sql_identifier(&get_env_or_default(
            "KP_SYNC_TARGET_SCHEMA",
            "kp_crm_replica_v3_test",
        ))?;
        // Restricción VPS: destino máximo inicial 3 conexiones (1 reservable para advisory lock)
        let target_max_connections = get_env_or_default("KP_SYNC_TARGET_MAX_CONNECTIONS", "3")
            .parse::<u32>()
            .unwrap_or(3);
        let target_min_connections = get_env_or_default("KP_SYNC_TARGET_MIN_CONNECTIONS", "1")
            .parse::<u32>()
            .unwrap_or(1);
        let target_timeout_secs = get_env_or_default("KP_SYNC_TARGET_TIMEOUT_SECS", "30")
            .parse::<u64>()
            .unwrap_or(30);

        let control_db = validate_sql_identifier(&get_env_or_default(
            "KP_SYNC_CONTROL_DB",
            "kp_control_v3_test",
        ))?;
        let reports_db =
            validate_sql_identifier(&get_env_or_default("KP_SYNC_REPORTS_DB", "kp_reportes"))?;

        let protocol = match std::env::var("KP_SYNC_PROTOCOL") {
            Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "v3" | "cdc16" | "cdc-16" => CdcProtocol::V3,
                "v2" | "legacy" | "pilot" => CdcProtocol::LegacyV2,
                other => {
                    return Err(ConfigError::InvalidValue {
                        key: "KP_SYNC_PROTOCOL".into(),
                        message: format!("Protocolo no soportado '{}'", other),
                    }
                    .into());
                }
            },
            Err(_) => {
                if environment == "pilot_v16"
                    || target_schema == "kp_crm_replica_v16_test"
                    || control_db == "kp_control_v16_test"
                    || target_schema == "kp_crm_cdc16_replica_testing"
                {
                    CdcProtocol::V3
                } else if environment == "pilot" || target_schema == "kp_crm_replica_v3_test" {
                    CdcProtocol::LegacyV2
                } else {
                    CdcProtocol::V3
                }
            }
        };

        // Validar base de datos de origen autorizada
        let authorized_source_dbs_str = get_env_or_default(
            "KP_SYNC_AUTHORIZED_SOURCE_DBS",
            "u480021566_prueba,u480021566_kpinvest_bd",
        );
        let authorized_source_dbs: Vec<String> = authorized_source_dbs_str
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let source_db_name =
            extract_db_name_from_url(&source_url).unwrap_or_else(|| "unknown".into());
        // Regla estricta: Una lista vacía de orígenes autorizados NO desactiva la protección
        if authorized_source_dbs.is_empty() || !authorized_source_dbs.contains(&source_db_name) {
            return Err(ConfigError::UnauthorizedSourceDatabase {
                db_name: source_db_name,
                authorized: authorized_source_dbs,
            }
            .into());
        }

        // Validación estricta de aislamiento del modo piloto v1/v2 (3 tablas)
        if environment == "pilot" {
            if protocol != CdcProtocol::LegacyV2 {
                return Err(ConfigError::PilotMisconfigured {
                    message: "El entorno 'pilot' (3 tablas) requiere KP_SYNC_PROTOCOL=v2".into(),
                }
                .into());
            }
            if source_db_name != "u480021566_prueba" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo piloto solo se autoriza el origen 'u480021566_prueba' (configurado: '{}')",
                        source_db_name
                    ),
                }
                .into());
            }
            if target_schema != "kp_crm_replica_v3_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo piloto el esquema réplica debe ser 'kp_crm_replica_v3_test' (configurado: '{}')",
                        target_schema
                    ),
                }
                .into());
            }
            if control_db != "kp_control_v3_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo piloto el esquema de control debe ser 'kp_control_v3_test' (configurado: '{}')",
                        control_db
                    ),
                }
                .into());
            }
            if execute_reports {
                return Err(ConfigError::PilotMisconfigured {
                    message: "En modo piloto la ejecución de reportes debe estar deshabilitada (KP_SYNC_EXECUTE_REPORTS=false)".into(),
                }
                .into());
            }
        }

        // Validación estricta de aislamiento del nuevo piloto candidato CDC-16 (pilot_v16)
        if environment == "pilot_v16" {
            if protocol != CdcProtocol::V3 {
                return Err(ConfigError::PilotMisconfigured {
                    message: "El entorno 'pilot_v16' requiere KP_SYNC_PROTOCOL=v3".into(),
                }
                .into());
            }
            if source_db_name != "u480021566_prueba" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 solo se autoriza el origen 'u480021566_prueba' (configurado: '{}')",
                        source_db_name
                    ),
                }
                .into());
            }
            if target_schema != "kp_crm_replica_v16_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 el esquema réplica debe ser 'kp_crm_replica_v16_test' (configurado: '{}')",
                        target_schema
                    ),
                }
                .into());
            }
            if control_db != "kp_control_v16_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 el esquema de control debe ser 'kp_control_v16_test' (configurado: '{}')",
                        control_db
                    ),
                }
                .into());
            }
            if execute_reports && reports_db != "kp_reportes_v16_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 con ejecución de reportes habilitada el esquema de reportes debe ser 'kp_reportes_v16_test' (configurado: '{}')",
                        reports_db
                    ),
                }
                .into());
            }
        }

        // Aislamiento cruzado: impedir ejecutar CDC-16 v3 sobre el piloto de 3 tablas o sobre la réplica Python activa en modo no-productivo
        if protocol == CdcProtocol::V3
            && (target_schema == "kp_crm_replica_v3_test" || control_db == "kp_control_v3_test")
        {
            return Err(ConfigError::PilotMisconfigured {
                message: "El protocolo CDC-16 v3 no puede ejecutarse sobre los esquemas del piloto v1/v2 (kp_crm_replica_v3_test / kp_control_v3_test)".into(),
            }
            .into());
        }

        let batch_size = get_env_or_default("KP_SYNC_BATCH_SIZE", "500")
            .parse::<usize>()
            .unwrap_or(500);
        let max_budget_secs = get_env_or_default("KP_SYNC_MAX_BUDGET_SECS", "600")
            .parse::<u64>()
            .unwrap_or(600);
        let retry_attempts = get_env_or_default("KP_SYNC_RETRY_ATTEMPTS", "3")
            .parse::<u32>()
            .unwrap_or(3);
        let retry_backoff_ms = get_env_or_default("KP_SYNC_RETRY_BACKOFF_MS", "500")
            .parse::<u64>()
            .unwrap_or(500);

        let default_tables = match protocol {
            CdcProtocol::V3 => CrmTable::all_in_dependency_order()
                .iter()
                .map(|t| t.table_name())
                .collect::<Vec<_>>()
                .join(","),
            CdcProtocol::LegacyV2 => "asignar_clientes,clientes_cuentas,users".to_string(),
        };
        let enabled_tables_str = get_env_or_default("KP_SYNC_ENABLED_TABLES", &default_tables);
        let enabled_tables = enabled_tables_str
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        Ok(Self {
            protocol,
            environment,
            allow_apply,
            log_format,
            periodo_activo,
            enabled_periods,
            execute_reports,
            source_url,
            source_max_connections,
            source_min_connections,
            source_timeout_secs,
            target_url,
            target_schema,
            target_max_connections,
            target_min_connections,
            target_timeout_secs,
            control_db,
            reports_db,
            authorized_source_dbs,
            source_db_name,
            batch_size,
            max_budget_secs,
            retry_attempts,
            retry_backoff_ms,
            enabled_tables,
        })
    }

    /// Valida que el modo de aplicación esté permitido en el entorno
    pub fn validate_for_apply(&self) -> Result<()> {
        if !self.allow_apply {
            return Err(ConfigError::ApplyNotAllowed.into());
        }
        Ok(())
    }

    /// Valida las condiciones estrictas de aislamiento y habilitación para el subcomando `reports`
    /// o la ejecución de reportes en línea.
    pub fn validate_reports_command(&self, apply: bool) -> Result<()> {
        if self.environment == "pilot" {
            return Err(ConfigError::PilotMisconfigured {
                message: "El entorno 'pilot' (3 tablas) no soporta ejecución de reportes".into(),
            }
            .into());
        }

        if self.environment == "pilot_v16" {
            if self.protocol != CdcProtocol::V3 {
                return Err(ConfigError::PilotMisconfigured {
                    message: "El entorno 'pilot_v16' requiere KP_SYNC_PROTOCOL=v3".into(),
                }
                .into());
            }
            if self.source_db_name != "u480021566_prueba" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 solo se autoriza el origen 'u480021566_prueba' (configurado: '{}')",
                        self.source_db_name
                    ),
                }
                .into());
            }
            if self.target_schema != "kp_crm_replica_v16_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 el esquema réplica debe ser 'kp_crm_replica_v16_test' (configurado: '{}')",
                        self.target_schema
                    ),
                }
                .into());
            }
            if self.control_db != "kp_control_v16_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 el esquema de control debe ser 'kp_control_v16_test' (configurado: '{}')",
                        self.control_db
                    ),
                }
                .into());
            }
            if self.reports_db != "kp_reportes_v16_test" {
                return Err(ConfigError::PilotMisconfigured {
                    message: format!(
                        "En modo pilot_v16 el esquema de reportes debe ser 'kp_reportes_v16_test' (configurado: '{}')",
                        self.reports_db
                    ),
                }
                .into());
            }
        }

        if apply {
            self.validate_for_apply()?;
            if !self.execute_reports {
                return Err(ConfigError::InvalidValue {
                    key: "KP_SYNC_EXECUTE_REPORTS".into(),
                    message:
                        "KP_SYNC_EXECUTE_REPORTS debe ser true para aplicar reportes (--apply)"
                            .into(),
                }
                .into());
            }
        }

        Ok(())
    }

    /// Modo de ejecución de reportes (`KP_SYNC_REPORT_MODE=incremental|full`),
    /// usando incremental por defecto para protocolo CDC-16 V3 y completo para LegacyV2.
    pub fn report_mode(&self) -> ReportMode {
        match std::env::var("KP_SYNC_REPORT_MODE")
            .ok()
            .map(|s| s.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("full") => ReportMode::Full,
            Some("incremental") => ReportMode::Incremental,
            _ => match self.protocol {
                CdcProtocol::V3 => ReportMode::Incremental,
                CdcProtocol::LegacyV2 => ReportMode::Full,
            },
        }
    }
}

/// Valida estrictamente identificadores SQL (nombres de esquemas y tablas)
pub fn validate_sql_identifier(identifier: &str) -> Result<String> {
    let trimmed = identifier.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(ConfigError::InvalidIdentifier {
            identifier: identifier.to_string(),
        }
        .into());
    }

    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(ConfigError::InvalidIdentifier {
            identifier: identifier.to_string(),
        }
        .into());
    }

    Ok(trimmed.to_string())
}

/// Extrae el nombre de base de datos desde una URL de conexión MySQL/MariaDB
pub fn extract_db_name_from_url(url_str: &str) -> Option<String> {
    if let Ok(parsed) = url::Url::parse(url_str) {
        let path = parsed.path().trim_start_matches('/');
        if !path.is_empty() {
            let db = path.split('?').next().unwrap_or(path);
            if !db.is_empty() {
                return Some(db.to_string());
            }
        }
    }
    None
}

fn get_env_or_default(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Resuelve credenciales soportando tanto variables de entorno como ficheros de systemd LoadCredential
fn resolve_credential_or_env(key: &str) -> Result<String> {
    if let Ok(credentials_dir) = std::env::var("CREDENTIALS_DIRECTORY") {
        let path = Path::new(&credentials_dir).join(key);
        if path.exists() {
            let content = fs::read_to_string(&path).map_err(|e| {
                ConfigError::CredentialsDirError(format!("Error leyendo {}: {}", path.display(), e))
            })?;
            return Ok(content.trim().to_string());
        }
    }

    std::env::var(key).map_err(|_| ConfigError::MissingKey(key.to_string()).into())
}
