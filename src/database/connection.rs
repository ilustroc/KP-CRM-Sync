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
            "SMALLINT" | "TINYINT" => {
                if let Ok(Some(val)) = row.try_get::<Option<i16>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<i8>, _>(col_name) {
                    RowValue::Integer(val as i64)
                } else if let Ok(Some(val)) = row.try_get::<Option<bool>, _>(col_name) {
                    RowValue::Boolean(val)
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
                } else {
                    RowValue::Null
                }
            }
        }
    }

    /// Lee una fila por clave primaria desde el origen (MariaDB)
    pub async fn fetch_source_row_by_pk(
        pool: &MySqlPool,
        table: CrmTable,
        pk_value: &str,
    ) -> Result<Option<DatabaseRow>> {
        let cols = table.replicated_columns().join(", ");
        let query_str = format!(
            "SELECT {} FROM `{}` WHERE `{}` = ? LIMIT 1",
            cols,
            table.table_name(),
            table.primary_key()
        );

        let row_opt = sqlx::query(&query_str)
            .bind(pk_value)
            .fetch_optional(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("Origen: {}", table.table_name()),
                source: e,
            })?;

        Ok(row_opt.map(|r| Self::row_to_database_row(&r, table.replicated_columns())))
    }

    /// Lee una fila por clave primaria desde el destino (MySQL)
    pub async fn fetch_target_row_by_pk(
        pool: &MySqlPool,
        table: CrmTable,
        pk_value: &str,
    ) -> Result<Option<DatabaseRow>> {
        let cols = table.replicated_columns().join(", ");
        let query_str = format!(
            "SELECT {} FROM `{}` WHERE `{}` = ? LIMIT 1",
            cols,
            table.table_name(),
            table.primary_key()
        );

        let row_opt = sqlx::query(&query_str)
            .bind(pk_value)
            .fetch_optional(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("Destino: {}", table.table_name()),
                source: e,
            })?;

        Ok(row_opt.map(|r| Self::row_to_database_row(&r, table.replicated_columns())))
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
}
