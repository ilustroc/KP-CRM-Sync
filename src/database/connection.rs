use crate::domain::row::{DatabaseRow, RowValue};
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use sqlx::mysql::MySqlRow;
use sqlx::{Column, MySqlPool, Row, TypeInfo};

pub struct DatabaseService;

impl DatabaseService {
    /// Convierte una fila MySqlRow a nuestra estructura canónica DatabaseRow
    pub fn row_to_database_row(row: &MySqlRow, allowed_columns: &[&str]) -> DatabaseRow {
        let mut db_row = DatabaseRow::new();

        for col in row.columns() {
            let col_name = col.name();
            if !allowed_columns.contains(&col_name) {
                continue;
            }

            let type_name = col.type_info().name();
            let value = Self::extract_column_value(row, col_name, type_name);
            db_row.insert(col_name.to_string(), value);
        }

        db_row
    }

    fn extract_column_value(row: &MySqlRow, col_name: &str, type_name: &str) -> RowValue {
        match type_name {
            "DECIMAL" | "NEWDECIMAL" => {
                if let Ok(Some(dec)) = row.try_get::<Option<Decimal>, _>(col_name) {
                    RowValue::Decimal(dec)
                } else if let Ok(Some(s)) = row.try_get::<Option<String>, _>(col_name) {
                    if let Ok(dec) = s.parse::<Decimal>() {
                        RowValue::Decimal(dec)
                    } else {
                        RowValue::Text(s)
                    }
                } else {
                    RowValue::Null
                }
            }
            "BIGINT" => {
                if let Ok(Some(val)) = row.try_get::<Option<i64>, _>(col_name) {
                    RowValue::Integer(val)
                } else if let Ok(Some(val)) = row.try_get::<Option<u64>, _>(col_name) {
                    RowValue::Unsigned(val)
                } else {
                    RowValue::Null
                }
            }
            "BIGINT UNSIGNED" | "SERIAL" => {
                if let Ok(Some(val)) = row.try_get::<Option<u64>, _>(col_name) {
                    RowValue::Unsigned(val)
                } else if let Ok(Some(val)) = row.try_get::<Option<i64>, _>(col_name) {
                    RowValue::Integer(val)
                } else {
                    RowValue::Null
                }
            }
            "INT" | "INTEGER" | "MEDIUMINT" => {
                if let Ok(Some(val)) = row.try_get::<Option<i32>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<u32>, _>(col_name) {
                    RowValue::Unsigned(val as u64)
                } else {
                    RowValue::Null
                }
            }
            "INT UNSIGNED" | "MEDIUMINT UNSIGNED" => {
                if let Ok(Some(val)) = row.try_get::<Option<u32>, _>(col_name) {
                    RowValue::Unsigned(val as u64)
                } else {
                    RowValue::Null
                }
            }
            "SMALLINT" | "SMALLINT UNSIGNED" | "TINYINT" | "TINYINT UNSIGNED" | "BOOLEAN"
            | "BOOL" | "BIT" => {
                if let Ok(Some(val)) = row.try_get::<Option<i8>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<u8>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<i16>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<u16>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<bool>, _>(col_name) {
                    RowValue::Integer(if val { 1 } else { 0 })
                } else if let Ok(Some(val)) = row.try_get::<Option<i32>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(val) = row.try_get::<i8, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(val) = row.try_get::<u8, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(val) = row.try_get::<bool, _>(col_name) {
                    RowValue::Integer(if val { 1 } else { 0 })
                } else {
                    RowValue::Null
                }
            }
            "DOUBLE" | "FLOAT" => {
                if let Ok(Some(val)) = row.try_get::<Option<f64>, _>(col_name) {
                    RowValue::Float(val)
                } else {
                    RowValue::Null
                }
            }
            "DATE" => {
                if let Ok(Some(d)) = row.try_get::<Option<NaiveDate>, _>(col_name) {
                    RowValue::Date(d)
                } else {
                    RowValue::Null
                }
            }
            "DATETIME" | "TIMESTAMP" => {
                if let Ok(Some(dt)) = row.try_get::<Option<DateTime<Utc>>, _>(col_name) {
                    RowValue::DateTime(dt)
                } else if let Ok(Some(ndt)) = row.try_get::<Option<NaiveDateTime>, _>(col_name) {
                    RowValue::DateTime(DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
                } else {
                    RowValue::Null
                }
            }
            "JSON" => {
                if let Ok(Some(val)) = row.try_get::<Option<serde_json::Value>, _>(col_name) {
                    RowValue::Json(val)
                } else if let Ok(Some(s)) = row.try_get::<Option<String>, _>(col_name) {
                    RowValue::Text(s)
                } else {
                    RowValue::Null
                }
            }
            // VARCHAR, CHAR, TEXT, ENUM y cadenas preservando ceros iniciales
            _ => {
                if let Ok(Some(val)) = row.try_get::<Option<String>, _>(col_name) {
                    RowValue::Text(val)
                } else if let Ok(Some(bytes)) = row.try_get::<Option<Vec<u8>>, _>(col_name) {
                    RowValue::Text(String::from_utf8_lossy(&bytes).to_string())
                } else if let Ok(Some(val)) = row.try_get::<Option<i64>, _>(col_name) {
                    RowValue::Integer(val)
                } else if let Ok(Some(val)) = row.try_get::<Option<i8>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<u8>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<bool>, _>(col_name) {
                    RowValue::Integer(if val { 1 } else { 0 })
                } else {
                    RowValue::Null
                }
            }
        }
    }

    /// Decodifica de forma segura columnas de texto o binarias (e.g. COLLATE ascii_bin / utf8mb4_bin)
    pub fn decode_str_or_bytes(row: &MySqlRow, col_name: &str) -> String {
        row.try_get::<String, _>(col_name)
            .or_else(|_| {
                row.try_get::<Vec<u8>, _>(col_name)
                    .map(|b| String::from_utf8_lossy(&b).to_string())
            })
            .unwrap_or_default()
    }

    /// Lee una fila por clave primaria desde el destino (MySQL)
    pub async fn fetch_target_rows_by_pks(
        pool: &MySqlPool,
        schema: &str,
        table: CrmTable,
        ids: &[u64],
    ) -> Result<std::collections::HashMap<u64, DatabaseRow>> {
        let mut result = std::collections::HashMap::new();
        for chunk in ids.chunks(200) {
            let _timing = crate::metrics::collector::StageTimer::start("records_dependencies", 1);
            let cols = table
                .pilot_columns()
                .iter()
                .map(|c| format!("`{c}`"))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT {cols} FROM `{schema}`.`{}` WHERE id IN ({})",
                table.table_name(),
                vec!["?"; chunk.len()].join(",")
            );
            let mut q = sqlx::query(&sql);
            for id in chunk {
                q = q.bind(*id);
            }
            for r in q
                .fetch_all(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{schema}.{} batch", table.table_name()),
                    source: e,
                })?
            {
                let row = Self::row_to_database_row(&r, table.pilot_columns());
                let id = row.get("id").and_then(|v| v.as_u64()).ok_or_else(|| {
                    crate::error::SyncAppError::Internal("Invalid destination primary key".into())
                })?;
                result.insert(id, row);
            }
        }
        Ok(result)
    }

    pub async fn fetch_target_row_by_pk(
        pool: &MySqlPool,
        schema: &str,
        table: CrmTable,
        pk_value: u64,
    ) -> Result<Option<DatabaseRow>> {
        let _timing = crate::metrics::collector::StageTimer::start("records_dependencies", 1);
        let cols_vec = table.replicated_columns();
        let cols = cols_vec
            .iter()
            .map(|c| format!("`{}`", c))
            .collect::<Vec<_>>()
            .join(", ");

        let query_str = format!(
            "SELECT {} FROM `{}`.`{}` WHERE `{}` = ? LIMIT 1",
            cols,
            schema,
            table.table_name(),
            table.primary_key()
        );

        let row_opt = sqlx::query(&query_str)
            .bind(pk_value)
            .fetch_optional(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{}.{}", schema, table.table_name()),
                source: e,
            })?;

        Ok(row_opt.map(|r| Self::row_to_database_row(&r, cols_vec)))
    }

    /// Obtiene la versión de la base de datos
    pub async fn get_db_version(pool: &MySqlPool, target_name: &str) -> Result<String> {
        let row = sqlx::query("SELECT VERSION() AS ver")
            .fetch_one(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: target_name.into(),
                source: e,
            })?;

        let version: String = row.try_get("ver").unwrap_or_else(|_| "Desconocida".into());
        Ok(version)
    }

    /// Verifica si una tabla existe en el esquema especificado
    pub async fn table_exists(pool: &MySqlPool, schema: &str, table: &str) -> Result<bool> {
        let row = sqlx::query(
            "SELECT COUNT(*) AS cnt FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
        )
        .bind(schema)
        .bind(table)
        .fetch_one(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{}.{}", schema, table),
            source: e,
        })?;

        let count: i64 = row.try_get("cnt").unwrap_or(0);
        Ok(count > 0)
    }

    /// Valida la integridad referencial en la réplica sombra tras drenar la cola
    pub async fn validate_shadow_replica_integrity(
        pool: &MySqlPool,
        schema: &str,
    ) -> Result<Vec<String>> {
        let mut violations = Vec::new();

        // 1. Asignaciones con cliente_cuenta_id huérfano
        let q1 = format!(
            "SELECT COUNT(*) AS cnt FROM `{}`.asignar_clientes a \
             LEFT JOIN `{}`.clientes_cuentas c ON a.cliente_cuenta_id = c.id \
             WHERE a.cliente_cuenta_id IS NOT NULL AND c.id IS NULL",
            schema, schema
        );
        let row1 =
            sqlx::query(&q1)
                .fetch_one(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{}.asignar_clientes FK check", schema),
                    source: e,
                })?;
        let cnt1: i64 = row1.try_get("cnt").unwrap_or(0);
        if cnt1 > 0 {
            violations.push(format!(
                "{} asignaciones con cliente_cuenta_id huérfano",
                cnt1
            ));
        }

        // 2. Asignaciones con asesor_destino_user_id huérfano
        let q2 = format!(
            "SELECT COUNT(*) AS cnt FROM `{}`.asignar_clientes a \
             LEFT JOIN `{}`.users u ON a.asesor_destino_user_id = u.id \
             WHERE a.asesor_destino_user_id IS NOT NULL AND u.id IS NULL",
            schema, schema
        );
        let row2 =
            sqlx::query(&q2)
                .fetch_one(pool)
                .await
                .map_err(|e| DatabaseError::QueryFailed {
                    target: format!("{}.asignar_clientes FK check asesor", schema),
                    source: e,
                })?;
        let cnt2: i64 = row2.try_get("cnt").unwrap_or(0);
        if cnt2 > 0 {
            violations.push(format!(
                "{} asignaciones con asesor_destino_user_id huérfano",
                cnt2
            ));
        }

        Ok(violations)
    }
}
