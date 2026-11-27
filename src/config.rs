use crate::error::{ConfigError, Result};
use crate::reports::period::PeriodManager;
use std::fmt;
use std::fs;
use std::path::Path;

#[derive(Clone)]
pub struct AppConfig {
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

    pub batch_size: usize,
    pub max_budget_secs: u64,
    pub retry_attempts: u32,
    pub retry_backoff_ms: u64,

    pub enabled_tables: Vec<String>,
}

impl fmt::Debug for AppConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppConfig")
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
            Ok(val) => val.parse::<u32>().map_err(|e| ConfigError::InvalidValue {
                key: "KP_SYNC_PERIODO_ACTIVO".into(),
                message: e.to_string(),
            })?,
            Err(_) => PeriodManager::current_period_lima(),
        };

        let enabled_periods_str = get_env_or_default("KP_SYNC_ENABLED_PERIODS", "202611,202612");
        let enabled_periods: Vec<u32> = enabled_periods_str
            .split(',')
            .filter_map(|s| s.trim().parse::<u32>().ok())
            .collect();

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
        let target_schema = get_env_or_default("KP_SYNC_TARGET_SCHEMA", "kp_crm_replica_v3_test");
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

        let control_db = get_env_or_default("KP_SYNC_CONTROL_DB", "kp_control");
        let reports_db = get_env_or_default("KP_SYNC_REPORTS_DB", "kp_reportes");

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

        // Piloto CDC: solo asignar_clientes, clientes_cuentas y users
        let enabled_tables_str = get_env_or_default(
            "KP_SYNC_ENABLED_TABLES",
            "asignar_clientes,clientes_cuentas,users",
        );
        let enabled_tables = enabled_tables_str
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        Ok(Self {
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
