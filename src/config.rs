use crate::error::{ConfigError, Result};
use std::env;
use std::fmt;
use std::fs;
use std::path::Path;

#[derive(Clone)]
pub struct AppConfig {
    pub environment: String,
    pub allow_apply: bool,
    pub log_format: String,
    pub periodo_activo: u32,

    pub source_url: String,
    pub source_max_connections: u32,
    pub source_min_connections: u32,
    pub source_timeout_secs: u64,

    pub target_url: String,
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
            .field("source_url", &"[PROTECTED_SOURCE_URL]")
            .field("source_max_connections", &self.source_max_connections)
            .field("source_min_connections", &self.source_min_connections)
            .field("source_timeout_secs", &self.source_timeout_secs)
            .field("target_url", &"[PROTECTED_TARGET_URL]")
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
        let periodo_activo = get_env_or_default("KP_SYNC_PERIODO_ACTIVO", "202611")
            .parse::<u32>()
            .map_err(|e| ConfigError::InvalidValue {
                key: "KP_SYNC_PERIODO_ACTIVO".into(),
                message: e.to_string(),
            })?;

        let source_url = resolve_credential_or_env("KP_SYNC_SOURCE_URL")?;
        let source_max_connections = get_env_or_default("KP_SYNC_SOURCE_MAX_CONNECTIONS", "5")
            .parse::<u32>()
            .unwrap_or(5);
        let source_min_connections = get_env_or_default("KP_SYNC_SOURCE_MIN_CONNECTIONS", "1")
            .parse::<u32>()
            .unwrap_or(1);
        let source_timeout_secs = get_env_or_default("KP_SYNC_SOURCE_TIMEOUT_SECS", "30")
            .parse::<u64>()
            .unwrap_or(30);

        let target_url = resolve_credential_or_env("KP_SYNC_TARGET_URL")?;
        let target_max_connections = get_env_or_default("KP_SYNC_TARGET_MAX_CONNECTIONS", "8")
            .parse::<u32>()
            .unwrap_or(8);
        let target_min_connections = get_env_or_default("KP_SYNC_TARGET_MIN_CONNECTIONS", "2")
            .parse::<u32>()
            .unwrap_or(2);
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
            source_url,
            source_max_connections,
            source_min_connections,
            source_timeout_secs,
            target_url,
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

    pub fn validate_for_apply(&self) -> Result<()> {
        if self.environment == "production" && !self.allow_apply {
            return Err(ConfigError::ApplyNotAllowed.into());
        }
        Ok(())
    }
}

fn get_env_or_default(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Permite cargar credenciales desde systemd LoadCredential (`CREDENTIALS_DIRECTORY`) o variable de entorno.
fn resolve_credential_or_env(key: &str) -> Result<String> {
    if let Ok(credentials_dir) = env::var("CREDENTIALS_DIRECTORY") {
        let cred_path = Path::new(&credentials_dir).join(key.to_lowercase());
        if cred_path.is_file() {
            if let Ok(content) = fs::read_to_string(&cred_path) {
                let trimmed = content.trim().to_string();
                if !trimmed.is_empty() {
                    return Ok(trimmed);
                }
            }
        }
    }

    env::var(key).map_err(|_| ConfigError::MissingVariable(key.to_string()).into())
}
