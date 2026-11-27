use crate::error::{LockError, Result};
use sqlx::pool::PoolConnection;
use sqlx::{MySql, MySqlPool, Row};
use uuid::Uuid;

pub struct DistributedSyncLock {
    pool: MySqlPool,
    conn: Option<PoolConnection<MySql>>,
    lock_name: String,
    run_id: Uuid,
    is_acquired: bool,
}

impl DistributedSyncLock {
    pub fn new(pool: MySqlPool, run_id: Uuid) -> Self {
        Self {
            pool,
            conn: None,
            lock_name: "kp_crm_sync_lock".to_string(),
            run_id,
            is_acquired: false,
        }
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

        // Registrar en tabla de control de bloqueos
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".into());
        let pid = std::process::id();

        let insert_lock_sql = "REPLACE INTO kp_control.crm_sync_locks \
             (lock_name, owner_run_id, acquired_at_utc, heartbeat_at_utc, hostname, pid) \
             VALUES (?, ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6), ?, ?)";

        let _ = sqlx::query(insert_lock_sql)
            .bind(&self.lock_name)
            .bind(self.run_id.to_string())
            .bind(hostname)
            .bind(pid)
            .execute(&mut *conn)
            .await;

        self.conn = Some(conn);
        self.is_acquired = true;
        tracing::info!(
            lock = self.lock_name,
            run_id = %self.run_id,
            "Bloqueo exclusivo de sincronización adquirido con éxito"
        );

        Ok(())
    }

    /// Actualiza el heartbeat del bloqueo para evitar que se considere abandonado
    pub async fn heartbeat(&mut self) -> Result<()> {
        if !self.is_acquired {
            return Ok(());
        }

        if let Some(ref mut conn) = self.conn {
            let update_sql = "UPDATE kp_control.crm_sync_locks \
                 SET heartbeat_at_utc = UTC_TIMESTAMP(6) \
                 WHERE lock_name = ? AND owner_run_id = ?";

            sqlx::query(update_sql)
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
            let delete_sql =
                "DELETE FROM kp_control.crm_sync_locks WHERE lock_name = ? AND owner_run_id = ?";
            let _ = sqlx::query(delete_sql)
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
