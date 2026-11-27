use crate::cdc::contract::{CdcAction, CdcRecord, CdcSourceReader};
use crate::domain::table::CrmTable;
use crate::error::{CdcError, Result};
use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{MySqlPool, Row};

pub struct MariaDbDirtyTableReader {
    pool: MySqlPool,
    dirty_table_name: String,
}

impl MariaDbDirtyTableReader {
    pub fn new(pool: MySqlPool) -> Self {
        Self {
            pool,
            dirty_table_name: "crm_sync_dirty".to_string(),
        }
    }

    pub fn with_table_name(pool: MySqlPool, table_name: String) -> Self {
        Self {
            pool,
            dirty_table_name: table_name,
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
}

#[async_trait::async_trait]
impl CdcSourceReader for MariaDbDirtyTableReader {
    async fn fetch_pending_batch(
        &self,
        tables: &[CrmTable],
        limit: usize,
    ) -> Result<Vec<CdcRecord>> {
        if tables.is_empty() {
            return Ok(Vec::new());
        }

        let table_names: Vec<String> = tables.iter().map(|t| t.table_name().to_string()).collect();
        let placeholders = vec!["?"; table_names.len()].join(", ");

        let query_str = format!(
            "SELECT id, tabla, fila_id, accion, revision_id, created_at_utc \
             FROM `{}` \
             WHERE tabla IN ({}) \
             ORDER BY id ASC \
             LIMIT {}",
            self.dirty_table_name, placeholders, limit
        );

        let mut query = sqlx::query(&query_str);
        for name in table_names {
            query = query.bind(name);
        }

        let rows = query
            .fetch_all(&self.pool)
            .await
            .map_err(|e| CdcError::ReadFailed(e.to_string()))?;

        let mut records = Vec::with_capacity(rows.len());

        for row in rows {
            let id: u64 = row
                .try_get::<u64, _>("id")
                .or_else(|_| row.try_get::<i64, _>("id").map(|v| v as u64))
                .unwrap_or(0);

            let table: String = row.try_get("tabla").unwrap_or_default();
            let row_id: String = row.try_get("fila_id").unwrap_or_default();
            let accion_str: String = row.try_get("accion").unwrap_or_default();
            let revision_id: String = row.try_get("revision_id").unwrap_or_default();

            let created_at_utc: DateTime<Utc> = row
                .try_get::<DateTime<Utc>, _>("created_at_utc")
                .or_else(|_| {
                    row.try_get::<NaiveDateTime, _>("created_at_utc")
                        .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
                })
                .unwrap_or_else(|_| Utc::now());

            if let Ok(action) = accion_str.parse::<CdcAction>() {
                records.push(CdcRecord {
                    id,
                    table,
                    row_id,
                    action,
                    revision_id,
                    created_at_utc,
                });
            } else {
                tracing::warn!(
                    id = id,
                    accion = accion_str,
                    "Acción CDC desconocida, ignorando registro"
                );
            }
        }

        Ok(records)
    }

    async fn acknowledge_revisions(&self, records: &[CdcRecord]) -> Result<usize> {
        if records.is_empty() {
            return Ok(0);
        }

        let mut total_deleted = 0;

        // Eliminamos confirmando id y revision_id exactos
        // Si la revisión cambió concurrentemente en origen, no se eliminará el nuevo cambio
        let delete_sql = format!(
            "DELETE FROM `{}` WHERE id = ? AND revision_id = ?",
            self.dirty_table_name
        );

        for record in records {
            let res = sqlx::query(&delete_sql)
                .bind(record.id)
                .bind(&record.revision_id)
                .execute(&self.pool)
                .await
                .map_err(|e| {
                    CdcError::AckFailed(format!(
                        "Fallo al confirmar id {} (revision {}): {}",
                        record.id, record.revision_id, e
                    ))
                })?;

            let rows_affected = res.rows_affected();
            if rows_affected == 0 {
                tracing::warn!(
                    id = record.id,
                    table = record.table,
                    row_id = record.row_id,
                    revision = record.revision_id,
                    "Revisión ya no estaba en dirty o fue actualizada concurrentemente"
                );
            }
            total_deleted += rows_affected as usize;
        }

        Ok(total_deleted)
    }
}
