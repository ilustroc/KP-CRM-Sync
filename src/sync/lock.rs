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

        // Retain ownership immediately so all later failures close the socket.
        self.is_acquired = true;
        self.conn = Some(conn);
        let conn = self.conn.as_mut().expect("lock connection");
        sqlx::query(&insert_lock_sql)
            .bind(&self.lock_name)
            .bind(self.run_id.to_string())
            .bind(hostname)
            .bind(pid)
            .execute(&mut **conn)
            .await
            .map_err(|e| {
                LockError::DatabaseError(format!(
                    "Error registrando bloqueo en {}.crm_sync_locks: {}",
                    self.control_db, e
                ))
            })?;

        tracing::info!(
            lock = self.lock_name,
            control_db = self.control_db,
            run_id = %self.run_id,
            "Bloqueo exclusivo de sincronización adquirido con éxito"
        );

        Ok(())
    }

    /// Verifica que la conexión que mantiene el bloqueo siga activa y sea dueña de GET_LOCK
    pub async fn verify_connection(&mut self) -> Result<()> {
        if !self.is_acquired {
            return Err(LockError::LockLost {
                lock_name: self.lock_name.clone(),
            }
            .into());
        }

        if let Some(ref mut conn) = self.conn {
            let row = sqlx::query(
                "SELECT IS_USED_LOCK(?) AS owner_conn_id, CONNECTION_ID() AS my_conn_id",
            )
            .bind(&self.lock_name)
            .fetch_one(&mut **conn)
            .await
            .map_err(|e| {
                self.is_acquired = false;
                LockError::LockLost {
                    lock_name: format!(
                        "{}: fallo al verificar propiedad del lock: {}",
                        self.lock_name, e
                    ),
                }
            })?;

            let owner_conn_id: Option<u64> = row
                .try_get::<Option<u64>, _>("owner_conn_id")
                .ok()
                .flatten()
                .or_else(|| {
                    row.try_get::<Option<i64>, _>("owner_conn_id")
                        .ok()
                        .flatten()
                        .map(|v| v as u64)
                });

            let my_conn_id: u64 = row
                .try_get::<u64, _>("my_conn_id")
                .or_else(|_| row.try_get::<i64, _>("my_conn_id").map(|v| v as u64))
                .map_err(|e| {
                    self.is_acquired = false;
                    LockError::LockLost {
                        lock_name: format!(
                            "{}: fallo leyendo CONNECTION_ID(): {}",
                            self.lock_name, e
                        ),
                    }
                })?;

            if owner_conn_id != Some(my_conn_id) {
                self.is_acquired = false;
                tracing::error!(
                    lock = self.lock_name,
                    owner = ?owner_conn_id,
                    my_conn = my_conn_id,
                    "La conexión dedicada ya no es propietaria del lock exclusivo (IS_USED_LOCK != CONNECTION_ID). Abortando."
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

        if let Some(conn) = self.conn.take() {
            // Never return an advisory-lock-owning connection to the pool.
            let mut conn = conn.detach();
            let sql = format!(
                "DELETE FROM `{}`.`crm_sync_locks` WHERE lock_name = ? AND owner_run_id = ?",
                self.control_db
            );
            let result = sqlx::query(&sql)
                .bind(&self.lock_name)
                .bind(self.run_id.to_string())
                .execute(&mut conn)
                .await;
            drop(conn);
            self.is_acquired = false;
            result.map_err(|e| LockError::ReleaseFailed {
                lock_name: self.lock_name.clone(),
                reason: e.to_string(),
            })?;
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

impl Drop for DistributedSyncLock {
    fn drop(&mut self) {
        if self.is_acquired {
            if let Some(conn) = self.conn.take() {
                // Desconectar del pool para cerrar el socket TCP de inmediato, garantizando
                // que el servidor MySQL libere automáticamente el advisory lock adquirido.
                conn.detach();
            }
        }
    }
}

/// Genera el nombre del bloqueo exclusivo aislado por base de datos de origen.
/// Protege la cola CDC del origen para que dos consumidores no confirmen simultáneamente
/// la misma fuente, independientemente del esquema de destino configurado.
pub fn generate_lock_name(source_db: &str, _target_schema: &str) -> String {
    let raw = format!("crm_sync_src_{}", source_db);
    if raw.len() > 64 {
        raw[..64].to_string()
    } else {
        raw
    }
}
