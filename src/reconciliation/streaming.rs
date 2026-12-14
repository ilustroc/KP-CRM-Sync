use crate::database::DatabaseService;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result};
use sqlx::{MySqlPool, Row};

pub struct TableStreamer;

impl TableStreamer {
    /// Lee un bloque ordenado por clave primaria evitando estrictamente OFFSET
    pub async fn fetch_next_chunk(
        pool: &MySqlPool,
        schema: Option<&str>,
        table: CrmTable,
        last_id: u64,
        limit: usize,
        is_source: bool,
    ) -> Result<Vec<DatabaseRow>> {
        let cols = table.replicated_columns().join(", ");
        let pk = table.primary_key();

        let table_spec = match schema {
            Some(s) => format!("`{}`.`{}`", s, table.table_name()),
            None => format!("`{}`", table.table_name()),
        };

        let query_sql = format!(
            "SELECT {} FROM {} WHERE `{}` > ? ORDER BY `{}` ASC LIMIT {}",
            cols, table_spec, pk, pk, limit
        );

        let target_desc = if is_source {
            format!("Origen {}", table.table_name())
        } else {
            format!("Destino {}", table_spec)
        };

        let rows = sqlx::query(&query_sql)
            .bind(last_id)
            .fetch_all(pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: target_desc,
                source: e,
            })?;

        let db_rows = rows
            .iter()
            .map(|r| DatabaseService::row_to_database_row(r, table.replicated_columns()))
            .collect();

        Ok(db_rows)
    }

    /// Obtiene el máximo ID existente en la tabla
    #[allow(dead_code)]
    pub async fn get_max_id(
        pool: &MySqlPool,
        schema: Option<&str>,
        table: CrmTable,
    ) -> Result<u64> {
        let table_spec = match schema {
            Some(s) => format!("`{}`.`{}`", s, table.table_name()),
            None => format!("`{}`", table.table_name()),
        };

        let query_sql = format!(
            "SELECT COALESCE(MAX(`{}`), 0) AS max_id FROM {}",
            table.primary_key(),
            table_spec
        );

        let row = sqlx::query(&query_sql).fetch_one(pool).await.map_err(|e| {
            DatabaseError::QueryFailed {
                target: table_spec,
                source: e,
            }
        })?;

        let max_id: u64 = row
            .try_get::<u64, _>("max_id")
            .or_else(|_| row.try_get::<i64, _>("max_id").map(|v| v as u64))
            .unwrap_or(0);

        Ok(max_id)
    }
}
