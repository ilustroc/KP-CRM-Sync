use crate::cdc::contract::{
    AckDiagnosis, AckStatus, CdcRecord, CdcSnapshotBatch, CdcSourceReader, CdcState,
};
use crate::database::DatabaseService;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;
use crate::error::{CdcError, DatabaseError, Result};
use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{MySqlPool, Row};
use std::collections::HashMap;

pub struct MariaDbDirtyTableReader {
    pool: MySqlPool,
    dirty_table_name: String,
    state_table_name: String,
}

impl MariaDbDirtyTableReader {
    pub fn new(pool: MySqlPool) -> Self {
        Self {
            pool,
            dirty_table_name: "crm_sync_dirty".to_string(),
            state_table_name: "crm_sync_state".to_string(),
        }
    }

    pub fn with_table_name(pool: MySqlPool, table_name: String) -> Self {
        Self {
            pool,
            dirty_table_name: table_name,
            state_table_name: "crm_sync_state".to_string(),
        }
    }

    /// Obtiene el total de registros pendientes en la cola CDC
    pub async fn count_pending(&self) -> Result<i64> {
        let query_str = format!("SELECT COUNT(*) AS cnt FROM `{}`", self.dirty_table_name);
        let row = sqlx::query(&query_str)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| CdcError::ReadFailed(e.to_string()))?;

        let cnt: i64 = row.try_get("cnt").unwrap_or(0);
        Ok(cnt)
    }

    /// Obtiene el estado actual del CDC en MariaDB Hostinger
    pub async fn get_state(&self) -> Result<CdcState> {
        let query_str = format!(
            "SELECT epoch, capture_active FROM `{}` WHERE id = 1",
            self.state_table_name
        );
        let row = sqlx::query(&query_str)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| CdcError::ReadFailed(e.to_string()))?;

        match row {
            Some(r) => {
                let epoch = DatabaseService::decode_str_or_bytes(&r, "epoch");
                let capture_active: u8 = r.try_get("capture_active").unwrap_or(0);
                Ok(CdcState {
                    epoch,
                    capture_active: capture_active == 1,
                })
            }
            None => Err(CdcError::StateMissing.into()),
        }
    }
}

#[async_trait::async_trait]
impl CdcSourceReader for MariaDbDirtyTableReader {
    async fn fetch_snapshot_batch(&self, limit: usize) -> Result<CdcSnapshotBatch> {
        // Regla obligatoria: Toda la lectura del lote se ejecuta en una única conexión
        // y bajo la misma vista transaccional con REPEATABLE READ y snapshot consistente.
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: "Origen MariaDB Hostinger (Snapshot)".into(),
                source: e,
            })?;

        // 1. Configurar snapshot consistente de solo lectura
        sqlx::query("SET SESSION time_zone = '+00:00'")
            .execute(&mut *conn)
            .await
            .map_err(|e| CdcError::ReadFailed(format!("Error estableciendo time_zone: {}", e)))?;

        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error configurando nivel de aislamiento: {}", e))
            })?;

        sqlx::query("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error iniciando consistent snapshot: {}", e))
            })?;

        // 2. Leer estado de captura en la misma transacción
        let state_query = format!(
            "SELECT epoch, capture_active FROM `{}` WHERE id = 1",
            self.state_table_name
        );
        let state_row = sqlx::query(&state_query)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error consultando crm_sync_state: {}", e))
            })?;

        let state = match state_row {
            Some(r) => {
                let epoch = DatabaseService::decode_str_or_bytes(&r, "epoch");
                let capture_active: u8 = r.try_get("capture_active").unwrap_or(0);
                CdcState {
                    epoch,
                    capture_active: capture_active == 1,
                }
            }
            None => {
                let _ = sqlx::query("COMMIT").execute(&mut *conn).await;
                return Err(CdcError::StateMissing.into());
            }
        };

        // 3. Consultar claves pendientes utilizando FORCE INDEX (crm_sync_poll)
        let dirty_query = format!(
            "SELECT tabla, fila_id, revision, fecha_utc \
             FROM `{}` FORCE INDEX (crm_sync_poll) \
             ORDER BY fecha_utc, tabla, fila_id \
             LIMIT {}",
            self.dirty_table_name, limit
        );

        let dirty_rows = sqlx::query(&dirty_query)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!("Error consultando crm_sync_dirty: {}", e))
            })?;

        let mut records = Vec::with_capacity(dirty_rows.len());
        let mut ids_by_table: HashMap<String, Vec<u64>> = HashMap::new();

        for row in dirty_rows {
            let tabla = DatabaseService::decode_str_or_bytes(&row, "tabla");
            let fila_id: u64 = row
                .try_get::<u64, _>("fila_id")
                .or_else(|_| row.try_get::<i64, _>("fila_id").map(|v| v as u64))
                .unwrap_or(0);

            let revision = DatabaseService::decode_str_or_bytes(&row, "revision");
            let fecha_utc: DateTime<Utc> = row
                .try_get::<DateTime<Utc>, _>("fecha_utc")
                .or_else(|_| {
                    row.try_get::<NaiveDateTime, _>("fecha_utc")
                        .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
                })
                .unwrap_or_else(|_| Utc::now());

            records.push(CdcRecord {
                tabla: tabla.clone(),
                fila_id,
                revision,
                fecha_utc,
            });

            ids_by_table.entry(tabla).or_default().push(fila_id);
        }

        // 4. Cargar proyecciones de las filas de negocio bajo el mismo snapshot consistente
        let mut source_rows = HashMap::new();

        for (table_name, mut ids) in ids_by_table {
            ids.sort_unstable();
            ids.dedup();

            let crm_table = match CrmTable::from_name(&table_name) {
                Some(t) if t.is_pilot() => t,
                _ => {
                    tracing::warn!(
                        table = table_name,
                        "Tabla no autorizada o no contemplada en el piloto CDC, omitiendo lectura"
                    );
                    continue;
                }
            };

            let pilot_columns = crm_table.pilot_columns();
            let cols_sql = pilot_columns
                .iter()
                .map(|c| format!("`{}`", c))
                .collect::<Vec<_>>()
                .join(", ");

            // Paginamos por lotes de 200 IDs para no exceder los límites de parámetros SQL
            for chunk in ids.chunks(200) {
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let query_sql = format!(
                    "SELECT {} FROM `{}` WHERE `{}` IN ({})",
                    cols_sql,
                    crm_table.table_name(),
                    crm_table.primary_key(),
                    placeholders
                );

                let mut query = sqlx::query(&query_sql);
                for id in chunk {
                    query = query.bind(*id);
                }

                let bus_rows = query.fetch_all(&mut *conn).await.map_err(|e| {
                    CdcError::ReadFailed(format!(
                        "Error leyendo proyección de '{}' en snapshot: {}",
                        table_name, e
                    ))
                })?;

                for r in bus_rows {
                    let db_row = DatabaseService::row_to_database_row(&r, pilot_columns);
                    if let Some(id_val) = db_row.get("id").and_then(|v| v.as_u64()) {
                        source_rows.insert((table_name.clone(), id_val), db_row);
                    }
                }
            }
        }

        // 5. Cerrar la transacción corta de origen
        sqlx::query("COMMIT")
            .execute(&mut *conn)
            .await
            .map_err(|e| CdcError::ReadFailed(format!("Error cerrando snapshot COMMIT: {}", e)))?;

        Ok(CdcSnapshotBatch {
            state,
            records,
            source_rows,
        })
    }

    async fn acknowledge_revision(
        &self,
        epoch: &str,
        tabla: &str,
        fila_id: u64,
        revision: &str,
    ) -> Result<AckStatus> {
        let ack_sql = "CALL crm_sync_ack_v1(?, ?, ?, ?)";
        let row = sqlx::query(ack_sql)
            .bind(epoch)
            .bind(tabla)
            .bind(fila_id)
            .bind(revision)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                CdcError::AckFailed(format!(
                    "Error ejecutando crm_sync_ack_v1({}, {}, {}): {}",
                    tabla, fila_id, revision, e
                ))
            })?;

        let confirmed: i64 = row
            .try_get::<i64, _>("confirmed")
            .or_else(|_| row.try_get::<i32, _>("confirmed").map(|v| v as i64))
            .or_else(|_| row.try_get::<u64, _>("confirmed").map(|v| v as i64))
            .or_else(|_| row.try_get::<i64, _>(0))
            .unwrap_or(0);

        if confirmed == 1 {
            Ok(AckStatus::Confirmed)
        } else {
            Ok(AckStatus::Rejected)
        }
    }

    async fn diagnose_rejected_ack(
        &self,
        expected_epoch: &str,
        tabla: &str,
        fila_id: u64,
        expected_revision: &str,
    ) -> Result<AckDiagnosis> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: "Diagnóstico consistente de ACK en origen".into(),
                source: e,
            })?;

        sqlx::query("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!(
                    "Error iniciando snapshot para diagnóstico ACK: {}",
                    e
                ))
            })?;

        // 1. Leer estado actual de captura y época bajo el snapshot
        let state_query = format!(
            "SELECT epoch, capture_active FROM `{}` WHERE id = 1",
            self.state_table_name
        );
        let state_row = sqlx::query(&state_query)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!(
                    "Error consultando crm_sync_state en diagnóstico: {}",
                    e
                ))
            })?;

        let (current_epoch, capture_active) = match state_row {
            Some(r) => {
                let ep = DatabaseService::decode_str_or_bytes(&r, "epoch");
                let ca: u8 = r.try_get("capture_active").unwrap_or(0);
                (ep, ca == 1)
            }
            None => {
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Ok(AckDiagnosis::EpochMismatchOrInactive);
            }
        };

        if !capture_active || current_epoch != expected_epoch {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            return Ok(AckDiagnosis::EpochMismatchOrInactive);
        }

        // 2. Consultar crm_sync_dirty bajo la misma transacción
        let check_query = format!(
            "SELECT revision FROM `{}` WHERE tabla = ? AND fila_id = ?",
            self.dirty_table_name
        );
        let row_opt = sqlx::query(&check_query)
            .bind(tabla)
            .bind(fila_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| {
                CdcError::ReadFailed(format!(
                    "Error verificando revisión rechazada en crm_sync_dirty: {}",
                    e
                ))
            })?;

        let _ = sqlx::query("COMMIT").execute(&mut *conn).await;

        match row_opt {
            Some(r) => {
                let current_rev = DatabaseService::decode_str_or_bytes(&r, "revision");
                if current_rev != expected_revision {
                    Ok(AckDiagnosis::Superseded {
                        current_revision: current_rev,
                    })
                } else {
                    Ok(AckDiagnosis::SameRevisionStillPending {
                        current_revision: current_rev,
                    })
                }
            }
            None => Ok(AckDiagnosis::AlreadyAbsent),
        }
    }
}
