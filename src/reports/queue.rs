use crate::error::{DatabaseError, Result};
use serde_json::Value;
use sqlx::{MySql, MySqlPool, Row, Transaction};
use uuid::Uuid;

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct PendingReportItem {
    pub id: u64,
    pub run_id: String,
    pub reporte_codigo: String,
    pub periodo: u32,
    pub estado: String,
    pub intentos: u32,
}

pub struct ReportQueue;

impl ReportQueue {
    /// Encola una tarea de refresco de reporte dentro de la transacción activa de la réplica
    pub async fn enqueue<'a>(
        tx: &mut Transaction<'a, MySql>,
        control_db: &str,
        run_id: Uuid,
        reporte_codigo: &str,
        periodo: u32,
        metadatos_alcance: Option<&Value>,
    ) -> Result<()> {
        let _timing = crate::metrics::collector::StageTimer::start("audit", 1);
        let insert_sql = format!(
            "INSERT INTO `{}`.`crm_sync_reportes_pendientes` \
             (run_id, reporte_codigo, periodo, estado, intentos, metadatos_alcance, created_at_utc, updated_at_utc) \
             VALUES (?, ?, ?, 'pending', 0, ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
            control_db
        );

        sqlx::query(&insert_sql)
            .bind(run_id.to_string())
            .bind(reporte_codigo)
            .bind(periodo)
            .bind(metadatos_alcance)
            .execute(&mut **tx)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_reportes_pendientes", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Obtiene las tareas pendientes de procesar
    pub async fn fetch_pending(
        pool: &MySqlPool,
        control_db: &str,
        limit: usize,
    ) -> Result<Vec<PendingReportItem>> {
        let select_sql = format!(
            "SELECT id, run_id, reporte_codigo, periodo, estado, intentos \
             FROM `{}`.`crm_sync_reportes_pendientes` \
             WHERE estado IN ('pending', 'failed') AND intentos < 5 \
             ORDER BY id ASC \
             LIMIT ?",
            control_db
        );

        let rows = sqlx::query(&select_sql)
            .bind(limit as u32)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_reportes_pendientes", control_db),
                source: e,
            })?;

        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let id: u64 = row.try_get("id").unwrap_or(0);
            let run_id: String = row.try_get("run_id").unwrap_or_default();
            let reporte_codigo: String = row.try_get("reporte_codigo").unwrap_or_default();
            let periodo: u32 = row.try_get("periodo").unwrap_or(202611);
            let estado: String = row.try_get("estado").unwrap_or_default();
            let intentos: u32 = row.try_get("intentos").unwrap_or(0);

            items.push(PendingReportItem {
                id,
                run_id,
                reporte_codigo,
                periodo,
                estado,
                intentos,
            });
        }

        Ok(items)
    }

    /// Actualiza el estado de la tarea en la cola
    pub async fn update_status(
        pool: &MySqlPool,
        control_db: &str,
        id: u64,
        nuevo_estado: &str,
        error_msg: Option<&str>,
    ) -> Result<()> {
        let update_sql = if nuevo_estado == "completed" {
            format!(
                "UPDATE `{}`.`crm_sync_reportes_pendientes` \
                 SET estado = 'completed', completed_at_utc = UTC_TIMESTAMP(6), updated_at_utc = UTC_TIMESTAMP(6) \
                 WHERE id = ?",
                control_db
            )
        } else {
            format!(
                "UPDATE `{}`.`crm_sync_reportes_pendientes` \
                 SET estado = ?, intentos = intentos + 1, ultimo_error = ?, updated_at_utc = UTC_TIMESTAMP(6) \
                 WHERE id = ?",
                control_db
            )
        };

        let mut query = sqlx::query(&update_sql);
        if nuevo_estado == "completed" {
            query = query.bind(id);
        } else {
            query = query.bind(nuevo_estado).bind(error_msg).bind(id);
        }

        query
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_reportes_pendientes", control_db),
                source: e,
            })?;

        Ok(())
    }

    /// Recupera tareas atascadas en 'in_progress' tras caída del proceso (> 15 minutos)
    pub async fn recover_stale_in_progress(pool: &MySqlPool, control_db: &str) -> Result<u64> {
        let sql = format!(
            "UPDATE `{}`.`crm_sync_reportes_pendientes` \
             SET estado = 'failed', \
                 ultimo_error = COALESCE(ultimo_error, 'recovered: stale in_progress report task'), \
                 updated_at_utc = UTC_TIMESTAMP(6) \
             WHERE estado = 'in_progress' \
               AND updated_at_utc < UTC_TIMESTAMP(6) - INTERVAL 15 MINUTE",
            control_db
        );
        Ok(sqlx::query(&sql)
            .execute(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_reportes_pendientes", control_db),
                source: e,
            })?
            .rows_affected())
    }

    /// Recupera tareas pendientes, fallidas o diferidas con excepciones pendientes de revisión.
    /// Solo recupera tareas huérfanas en 'in_progress' cuando `recover_stale` es true (`--apply`).
    /// Las tareas en estado 'deferred' permanecen elegibles sin agotarse por `intentos < 5`
    /// para no perder revisiones pendientes ante reintentos periódicos.
    pub async fn fetch_pending_incremental(
        pool: &MySqlPool,
        control_db: &str,
        limit: usize,
        recover_stale: bool,
    ) -> Result<Vec<PendingReportItem>> {
        if recover_stale {
            let _ = Self::recover_stale_in_progress(pool, control_db).await?;
        }
        let select_sql = format!(
            "SELECT id, run_id, reporte_codigo, periodo, estado, intentos \
             FROM `{}`.`crm_sync_reportes_pendientes` \
             WHERE (estado IN ('pending', 'failed') AND intentos < 5) \
                OR estado = 'deferred' \
             ORDER BY id ASC \
             LIMIT ?",
            control_db
        );

        let rows = sqlx::query(&select_sql)
            .bind(limit as u32)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.crm_sync_reportes_pendientes", control_db),
                source: e,
            })?;

        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let id: u64 = row.try_get("id").unwrap_or(0);
            let run_id: String = row.try_get("run_id").unwrap_or_default();
            let reporte_codigo: String = row.try_get("reporte_codigo").unwrap_or_default();
            let periodo: u32 = row.try_get("periodo").unwrap_or(0);
            let estado: String = row.try_get("estado").unwrap_or_default();
            let intentos: u32 = row.try_get("intentos").unwrap_or(0);

            items.push(PendingReportItem {
                id,
                run_id,
                reporte_codigo,
                periodo,
                estado,
                intentos,
            });
        }

        Ok(items)
    }

    /// Marca un lote como 'deferred' persistiendo en `metadatos_alcance` las excepciones
    /// detectadas tras aplicar los cambios válidos, preservando las tareas para revisión y reintento.
    pub async fn mark_batch_deferred_with_exceptions(
        pool: &MySqlPool,
        control_db: &str,
        ids: &[u64],
        error_msg: &str,
        exceptions_metadata: &Value,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        for chunk in ids.chunks(200) {
            let ph = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "UPDATE `{}`.`crm_sync_reportes_pendientes` \
                 SET estado = 'deferred', \
                     intentos = intentos + 1, \
                     ultimo_error = ?, \
                     metadatos_alcance = ?, \
                     completed_at_utc = NULL, \
                     updated_at_utc = UTC_TIMESTAMP(6) \
                 WHERE id IN ({})",
                control_db, ph
            );

            let mut q = sqlx::query(&sql).bind(error_msg).bind(exceptions_metadata);
            for id in chunk {
                q = q.bind(*id);
            }
            q.execute(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{}.crm_sync_reportes_pendientes", control_db),
                    source: e,
                })?;
        }
        Ok(())
    }

    /// Actualiza en bloque el estado de múltiples tareas coalescidas
    pub async fn mark_batch_status(
        pool: &MySqlPool,
        control_db: &str,
        ids: &[u64],
        nuevo_estado: &str,
        error_msg: Option<&str>,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        for chunk in ids.chunks(200) {
            let ph = vec!["?"; chunk.len()].join(",");
            let sql = if nuevo_estado == "completed" {
                format!(
                    "UPDATE `{}`.`crm_sync_reportes_pendientes` \
                     SET estado = 'completed', ultimo_error = NULL, completed_at_utc = UTC_TIMESTAMP(6), updated_at_utc = UTC_TIMESTAMP(6) \
                     WHERE id IN ({})",
                    control_db, ph
                )
            } else if nuevo_estado == "in_progress" {
                format!(
                    "UPDATE `{}`.`crm_sync_reportes_pendientes` \
                     SET estado = 'in_progress', updated_at_utc = UTC_TIMESTAMP(6) \
                     WHERE id IN ({})",
                    control_db, ph
                )
            } else {
                format!(
                    "UPDATE `{}`.`crm_sync_reportes_pendientes` \
                     SET estado = ?, intentos = intentos + 1, ultimo_error = ?, updated_at_utc = UTC_TIMESTAMP(6) \
                     WHERE id IN ({})",
                    control_db, ph
                )
            };

            let mut q = sqlx::query(&sql);
            if nuevo_estado != "completed" && nuevo_estado != "in_progress" {
                q = q.bind(nuevo_estado).bind(error_msg);
            }
            for id in chunk {
                q = q.bind(*id);
            }
            q.execute(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{}.crm_sync_reportes_pendientes", control_db),
                    source: e,
                })?;
        }
        Ok(())
    }
}
