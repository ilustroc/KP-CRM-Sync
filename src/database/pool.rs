use crate::config::AppConfig;
use crate::error::{DatabaseError, Result};
use sqlx::mysql::MySqlPoolOptions;
use sqlx::{Executor, MySqlPool};
use std::time::Duration;

#[derive(Clone)]
pub struct DbPools {
    pub source: MySqlPool,
    pub target: MySqlPool,
    pub config: AppConfig,
}

impl DbPools {
    pub async fn init(config: &AppConfig) -> Result<Self> {
        let source_timeout = Duration::from_secs(config.source_timeout_secs);

        tracing::info!(
            max_conns = config.source_max_connections,
            timeout_secs = config.source_timeout_secs,
            "Inicializando pool de conexiones a origen (MariaDB Hostinger)..."
        );

        let source = MySqlPoolOptions::new()
            .max_connections(config.source_max_connections)
            .min_connections(config.source_min_connections)
            .acquire_timeout(source_timeout)
            .idle_timeout(Duration::from_secs(60))
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    conn.execute("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
                        .await?;
                    conn.execute("SET SESSION time_zone = '+00:00'").await?;
                    Ok(())
                })
            })
            .connect(&config.source_url)
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: "Origen (MariaDB Hostinger)".into(),
                source: e,
            })?;

        tracing::info!(
            max_conns = config.target_max_connections,
            timeout_secs = config.target_timeout_secs,
            "Inicializando pool de conexiones a destino (MySQL VPS)..."
        );

        let target = Self::init_target_only(config).await?;

        Ok(Self {
            source,
            target,
            config: config.clone(),
        })
    }

    pub async fn init_target_only(config: &AppConfig) -> Result<MySqlPool> {
        let target_timeout = Duration::from_secs(config.target_timeout_secs);
        MySqlPoolOptions::new()
            .max_connections(config.target_max_connections)
            .min_connections(config.target_min_connections)
            .acquire_timeout(target_timeout)
            .idle_timeout(Duration::from_secs(60))
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    conn.execute("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
                        .await?;
                    conn.execute("SET SESSION time_zone = '+00:00'").await?;
                    Ok(())
                })
            })
            .connect(&config.target_url)
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: "Destino (MySQL VPS)".into(),
                source: e,
            })
            .map_err(Into::into)
    }
}
