use crate::error::{LockError, Result};
use sqlx::pool::PoolConnection;
use sqlx::{MySql, MySqlPool, Row};
use uuid::Uuid;

pub struct DistributedSyncLock {
    pool: MySqlPool,
    conn: Option<PoolConnection<MySql>>,
    control_db: String,
    lock_name: String,
    run_id: Uuid,
    is_acquired: bool,
}

impl DistributedSyncLock {
    pub fn new(pool: MySqlPool, control_db: String, lock_name: String, run_id: Uuid) -> Self {
        Self {
            pool,
            conn: None,
            control_db,
            lock_name,
            run_id,
            is_acquired: false,
        }
    }

    /// Genera el nombre del bloqueo exclusivo aislado por base de datos de origen y esquema de destino
    pub fn generate_lock_name(source_db: &str, target_schema: &str) -> String {
        generate_lock_name(source_db, target_schema)
    }

    /// Intenta adquirir el bloqueo exclusivo en MySQL mediante GET_LOCK sobre una conexión dedicada
    pub async fn acquire(&mut self, timeout_secs: u32) -> Result<()> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| LockError::AlreadyLocked {
                lock_name: format!("{}: fallo adquiriendo conexión: {}", self.lock_name, e),
            })?;

        let query_str = "SELECT GET_LOCK(?, ?) AS lock_acquired";
        let row = sqlx::query(query_str)
            .bind(&self.lock_name)
            .bind(timeout_secs)
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| LockError::AlreadyLocked {
                lock_name: format!("{}: {}", self.lock_name, e),
            })?;

        let acquired: Option<i32> = row.try_get("lock_acquired").unwrap_or(Some(0));
        if acquired != Some(1) {
            return Err(LockError::AlreadyLocked {
                lock_name: self.lock_name.clone(),
            }
            .into());
        }

        // Registrar en tabla de control de bloqueos sin ignorar errores
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".into());
        let pid = std::process::id();

        let insert_lock_sql = format!(
            "REPLACE INTO `{}`.`crm_sync_locks` \
             (lock_name, owner_run_id, acquired_at_utc, heartbeat_at_utc, hostname, pid) \
             VALUES (?, ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), ?, ?)",
            self.control_db
        );

        sqlx::query(&insert_lock_sql)
            .bind(&self.lock_name)
            .bind(self.run_id.to_string())
            .bind(hostname)
            .bind(pid)
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                LockError::DatabaseError(format!(
                    "Error registrando bloqueo en {}.crm_sync_locks: {}",
                    self.control_db, e
                ))
            })?;

        self.conn = Some(conn);
        self.is_acquired = true;
        tracing::info!(
            lock = self.lock_name,
            control_db = self.control_db,
            run_id = %self.run_id,
            "Bloqueo exclusivo de sincronización adquirido con éxito"
        );

        Ok(())
    }

    /// Verifica que la conexión que mantiene el bloqueo siga activa
    pub async fn verify_connection(&mut self) -> Result<()> {
        if !self.is_acquired {
            return Err(LockError::LockLost {
                lock_name: self.lock_name.clone(),
            }
            .into());
        }

        if let Some(ref mut conn) = self.conn {
            let ping_res = sqlx::query("SELECT 1").execute(&mut **conn).await;
            if ping_res.is_err() {
                self.is_acquired = false;
                tracing::error!(
                    lock = self.lock_name,
                    "La conexión dedicada del lock exclusivo se perdió. Abortando escrituras."
                );
                return Err(LockError::LockLost {
                    lock_name: self.lock_name.clone(),
                }
                .into());
            }
            Ok(())
        } else {
            self.is_acquired = false;
            Err(LockError::LockLost {
                lock_name: self.lock_name.clone(),
            }
            .into())
        }
    }

    /// Actualiza el heartbeat del bloqueo para evitar que se considere abandonado
    pub async fn heartbeat(&mut self) -> Result<()> {
        if !self.is_acquired {
            return Ok(());
        }

        self.verify_connection().await?;

        if let Some(ref mut conn) = self.conn {
            let update_sql = format!(
                "UPDATE `{}`.`crm_sync_locks` \
                 SET heartbeat_at_utc = UTC_TIMESTAMP(6) \
                 WHERE lock_name = ? AND owner_run_id = ?",
                self.control_db
            );

            sqlx::query(&update_sql)
                .bind(&self.lock_name)
                .bind(self.run_id.to_string())
                .execute(&mut **conn)
                .await
                .map_err(|e| LockError::HeartbeatFailed {
                    lock_name: self.lock_name.clone(),
                    reason: e.to_string(),
                })?;
        }

        Ok(())
    }

    /// Libera el bloqueo explícitamente
    pub async fn release(&mut self) -> Result<()> {
        if !self.is_acquired {
            return Ok(());
        }

        if let Some(mut conn) = self.conn.take() {
            let delete_sql = format!(
                "DELETE FROM `{}`.`crm_sync_locks` WHERE lock_name = ? AND owner_run_id = ?",
                self.control_db
            );
            let _ = sqlx::query(&delete_sql)
                .bind(&self.lock_name)
                .bind(self.run_id.to_string())
                .execute(&mut *conn)
                .await;

            let release_sql = "SELECT RELEASE_LOCK(?) AS lock_released";
            let _ = sqlx::query(release_sql)
                .bind(&self.lock_name)
                .fetch_optional(&mut *conn)
                .await;
        }

        self.is_acquired = false;
        tracing::info!(
            lock = self.lock_name,
            run_id = %self.run_id,
            "Bloqueo exclusivo de sincronización liberado"
        );

        Ok(())
    }
}

/// Genera el nombre del bloqueo exclusivo aislado por base de datos de origen y esquema de destino
pub fn generate_lock_name(source_db: &str, target_schema: &str) -> String {
    let raw = format!("crm_sync_lock_{}_{}", source_db, target_schema);
    if raw.len() > 64 {
        raw[..64].to_string()
    } else {
        raw
    }
}
