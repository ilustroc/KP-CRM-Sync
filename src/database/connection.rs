use crate::domain::key::{CdcKey, CdcKeyKind};
use crate::domain::manifest::{normalize_mysql_type, ManifestV3};
use crate::domain::row::{DatabaseRow, RowValue};
use crate::domain::table::CrmTable;
use crate::error::{DatabaseError, Result, SyncAppError, SyncError};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use sqlx::mysql::MySqlRow;
use sqlx::{Column, MySqlPool, Row, TypeInfo};
use std::collections::{HashMap, HashSet};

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
            "TINYINT UNSIGNED" | "SMALLINT UNSIGNED" => {
                if let Ok(Some(val)) = row.try_get::<Option<u16>, _>(col_name) {
                    RowValue::Unsigned(val as u64)
                } else if let Ok(Some(val)) = row.try_get::<Option<u8>, _>(col_name) {
                    RowValue::Unsigned(val as u64)
                } else {
                    RowValue::Null
                }
            }
            "SMALLINT" | "TINYINT" | "BOOLEAN" | "BOOL" | "BIT" => {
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
            // VARCHAR, CHAR, TEXT, LONGTEXT (incluyendo JSON en texto), ENUM preservando bytes exactos
            _ => {
                if let Ok(Some(val)) = row.try_get::<Option<String>, _>(col_name) {
                    RowValue::Text(val)
                } else if let Ok(Some(bytes)) = row.try_get::<Option<Vec<u8>>, _>(col_name) {
                    match String::from_utf8(bytes) {
                        Ok(s) => RowValue::Text(s),
                        Err(e) => RowValue::Text(String::from_utf8_lossy(e.as_bytes()).to_string()),
                    }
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

    /// Lee filas por PK desde destino (piloto v1/v2 heredado)
    pub async fn fetch_target_rows_by_pks(
        pool: &MySqlPool,
        schema: &str,
        table: CrmTable,
        ids: &[u64],
    ) -> Result<HashMap<u64, DatabaseRow>> {
        let mut result = HashMap::new();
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
                    SyncAppError::Internal("Invalid destination primary key".into())
                })?;
                result.insert(id, row);
            }
        }
        Ok(result)
    }

    /// Lee filas por clave CDC (`uint` o `text`) en lotes para cualquiera de las 16 tablas usando un pool.
    pub async fn fetch_rows_by_cdc_keys(
        pool: &MySqlPool,
        schema: Option<&str>,
        table: CrmTable,
        keys: &[CdcKey],
    ) -> Result<HashMap<CdcKey, DatabaseRow>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| DatabaseError::ConnectionFailed {
                target: format!("fetch_rows_by_cdc_keys {}", table.table_name()),
                source: e,
            })?;
        Self::fetch_rows_by_cdc_keys_conn(&mut conn, schema, table, keys).await
    }

    /// Lee filas por clave CDC (`uint` o `text`) en lotes usando una conexión/transacción existente.
    /// Para claves `text` (`notifications`), usa `JSON_TABLE` para mapear el alias de collation
    /// al identificador solicitado exacto, conservando a la vez el valor real almacenado en `id`.
    pub async fn fetch_rows_by_cdc_keys_conn(
        conn: &mut sqlx::MySqlConnection,
        schema: Option<&str>,
        table: CrmTable,
        keys: &[CdcKey],
    ) -> Result<HashMap<CdcKey, DatabaseRow>> {
        let mut result = HashMap::new();
        if keys.is_empty() {
            return Ok(result);
        }

        let cols_slice = table.replicated_columns();
        let table_spec = match schema {
            Some(s) => format!("`{s}`.`{}`", table.table_name()),
            None => format!("`{}`", table.table_name()),
        };

        match table.key_kind() {
            CdcKeyKind::Uint => {
                let cols = cols_slice
                    .iter()
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(",");
                let mut uint_ids: Vec<u64> = keys.iter().filter_map(|k| k.as_u64()).collect();
                uint_ids.sort_unstable();
                uint_ids.dedup();
                for chunk in uint_ids.chunks(200) {
                    let _timing =
                        crate::metrics::collector::StageTimer::start("records_dependencies", 1);
                    let placeholders = vec!["?"; chunk.len()].join(",");
                    let sql =
                        format!("SELECT {cols} FROM {table_spec} WHERE id IN ({placeholders})");
                    let mut q = sqlx::query(&sql);
                    for id in chunk {
                        q = q.bind(*id);
                    }
                    let rows =
                        q.fetch_all(&mut *conn)
                            .await
                            .map_err(|e| DatabaseError::QueryFailed {
                                target: format!("{} batch", table.table_name()),
                                source: e,
                            })?;
                    for r in rows {
                        let db_row = Self::row_to_database_row(&r, cols_slice);
                        let key = db_row.get_cdc_key(table)?;
                        result.insert(key, db_row);
                    }
                }
            }
            CdcKeyKind::Text => {
                let cols = cols_slice
                    .iter()
                    .map(|c| format!("t.`{c}`"))
                    .collect::<Vec<_>>()
                    .join(",");
                for chunk in keys.chunks(200) {
                    let _timing =
                        crate::metrics::collector::StageTimer::start("records_dependencies", 1);
                    let json_payload = serde_json::Value::Array(
                        chunk
                            .iter()
                            .map(|k| serde_json::Value::String(k.value.clone()))
                            .collect(),
                    )
                    .to_string();
                    let sql = format!(
                        "SELECT j.req_id AS __req_id, {cols} \
                         FROM JSON_TABLE(?, '$[*]' COLUMNS (req_id VARCHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci PATH '$')) j \
                         JOIN {table_spec} t ON t.`id` = j.req_id"
                    );
                    let rows = sqlx::query(&sql)
                        .bind(json_payload)
                        .fetch_all(&mut *conn)
                        .await
                        .map_err(|e| DatabaseError::QueryFailed {
                            target: format!("{} text batch", table.table_name()),
                            source: e,
                        })?;
                    for r in rows {
                        let req_id = Self::decode_str_or_bytes(&r, "__req_id");
                        let db_row = Self::row_to_database_row(&r, cols_slice);
                        let _ = db_row.get_cdc_key(table)?;
                        result.insert(CdcKey::text(req_id), db_row);
                    }
                }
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
        let cols_vec = if schema == "kp_crm_replica_v3_test" && table.is_pilot() {
            table.pilot_columns()
        } else {
            table.replicated_columns()
        };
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

    /// Valida la integridad referencial en la réplica sombra de 3 tablas (piloto v1/v2)
    pub async fn validate_shadow_replica_integrity(
        pool: &MySqlPool,
        schema: &str,
    ) -> Result<Vec<String>> {
        let mut violations = Vec::new();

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

    /// Valida las 16 relaciones referenciales reales del manifiesto CDC-16 en un esquema destino.
    pub async fn validate_replica_integrity_16(
        pool: &MySqlPool,
        schema: &str,
    ) -> Result<Vec<String>> {
        let manifest = ManifestV3::get();
        let mut violations = Vec::new();

        for rel in &manifest.raw.relationships {
            let sql = format!(
                "SELECT COUNT(*) AS cnt FROM `{s}`.`{child}` c \
                 LEFT JOIN `{s}`.`{parent}` p ON p.`{pcol}` = c.`{col}` \
                 WHERE c.`{col}` IS NOT NULL AND p.`{pcol}` IS NULL",
                s = schema,
                child = rel.child,
                parent = rel.parent,
                col = rel.column,
                pcol = rel.parent_column
            );
            let row = sqlx::query(&sql).fetch_one(pool).await.map_err(|e| {
                DatabaseError::QueryFailed {
                    target: format!("{}.{} FK {}", schema, rel.child, rel.name),
                    source: e,
                }
            })?;
            let cnt: i64 = row.try_get("cnt").unwrap_or(0);
            if cnt > 0 {
                violations.push(format!(
                    "{}.{}.{}: {} referencias huérfanas hacia {}.{}",
                    schema, rel.child, rel.column, cnt, rel.parent, rel.parent_column
                ));
            }
        }

        Ok(violations)
    }

    /// Verificación fail-closed del esquema de réplica de 16 tablas / 194 columnas contra `manifest-v3.json`.
    pub async fn verify_replica_v3_schema(pool: &MySqlPool, schema: &str) -> Result<()> {
        let manifest = ManifestV3::get();
        let mut errors = Vec::new();

        let table_names: Vec<&str> = manifest
            .ordered_tables
            .iter()
            .map(CrmTable::table_name)
            .collect();
        let in_list = table_names
            .iter()
            .map(|t| format!("'{}'", t))
            .collect::<Vec<_>>()
            .join(",");

        let tbl_rows = sqlx::query(&format!(
            "SELECT CAST(TABLE_NAME AS CHAR) AS table_name, CAST(ENGINE AS CHAR) AS engine \
             FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ({in_list})"
        ))
        .bind(schema)
        .fetch_all(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{schema}.information_schema.TABLES"),
            source: e,
        })?;
        let mut engines = HashMap::new();
        for r in tbl_rows {
            engines.insert(
                Self::decode_str_or_bytes(&r, "table_name"),
                Self::decode_str_or_bytes(&r, "engine"),
            );
        }

        let col_rows = sqlx::query(&format!(
            "SELECT CAST(TABLE_NAME AS CHAR) AS table_name, CAST(COLUMN_NAME AS CHAR) AS column_name, \
             CAST(COLUMN_TYPE AS CHAR) AS column_type, CAST(COLLATION_NAME AS CHAR) AS collation_name, \
             CAST(IS_NULLABLE AS CHAR) AS is_nullable, CAST(EXTRA AS CHAR) AS extra \
             FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ({in_list})"
        ))
        .bind(schema)
        .fetch_all(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{schema}.information_schema.COLUMNS"),
            source: e,
        })?;

        #[derive(Debug)]
        struct ColMeta {
            col_type: String,
            collation: Option<String>,
            nullable: bool,
            extra: String,
        }
        let mut actual_cols: HashMap<String, HashMap<String, ColMeta>> = HashMap::new();
        for r in col_rows {
            let tbl = Self::decode_str_or_bytes(&r, "table_name");
            let col = Self::decode_str_or_bytes(&r, "column_name");
            let col_type = Self::decode_str_or_bytes(&r, "column_type");
            let collation = r
                .try_get::<Option<String>, _>("collation_name")
                .ok()
                .flatten();
            let nullable = Self::decode_str_or_bytes(&r, "is_nullable") == "YES";
            let extra = Self::decode_str_or_bytes(&r, "extra");
            actual_cols.entry(tbl).or_default().insert(
                col,
                ColMeta {
                    col_type,
                    collation,
                    nullable,
                    extra,
                },
            );
        }

        let pk_rows = sqlx::query(&format!(
            "SELECT CAST(TABLE_NAME AS CHAR) AS table_name, CAST(COLUMN_NAME AS CHAR) AS column_name \
             FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ({in_list}) AND INDEX_NAME = 'PRIMARY' \
             ORDER BY TABLE_NAME, SEQ_IN_INDEX"
        ))
        .bind(schema)
        .fetch_all(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{schema}.information_schema.STATISTICS"),
            source: e,
        })?;
        let mut pks: HashMap<String, Vec<String>> = HashMap::new();
        for r in pk_rows {
            pks.entry(Self::decode_str_or_bytes(&r, "table_name"))
                .or_default()
                .push(Self::decode_str_or_bytes(&r, "column_name"));
        }

        // Prohibir UNIQUE secundarios en réplica candidata (ver docs/cdc16-transport-v3.md)
        let uniq_rows = sqlx::query(&format!(
            "SELECT DISTINCT CAST(TABLE_NAME AS CHAR) AS table_name, CAST(INDEX_NAME AS CHAR) AS index_name \
             FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN ({in_list}) AND NON_UNIQUE = 0 AND INDEX_NAME <> 'PRIMARY'"
        ))
        .bind(schema)
        .fetch_all(pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{schema}.information_schema.UNIQUE"),
            source: e,
        })?;
        for r in uniq_rows {
            errors.push(format!(
                "{}: UNIQUE secundario inesperado {}",
                Self::decode_str_or_bytes(&r, "table_name"),
                Self::decode_str_or_bytes(&r, "index_name")
            ));
        }

        for &table in &manifest.ordered_tables {
            let tname = table.table_name();
            if engines.get(tname).map(String::as_str) != Some("InnoDB") {
                errors.push(format!("{tname}: engine no es InnoDB o tabla ausente"));
                continue;
            }
            if pks.get(tname).map(Vec::as_slice) != Some(&["id".to_string()][..]) {
                errors.push(format!("{tname}: PK no es exactamente (id)"));
            }

            let Some(tcols) = actual_cols.get(tname) else {
                errors.push(format!("{tname}: sin columnas"));
                continue;
            };
            let specs = manifest.columns_for(table);
            let mut expected_set = HashSet::new();
            for spec in specs {
                expected_set.insert(spec.name.as_str());
                match tcols.get(&spec.name) {
                    None => errors.push(format!("{tname}.{}: columna ausente", spec.name)),
                    Some(actual) => {
                        let actual_norm = normalize_mysql_type(&actual.col_type);
                        if actual_norm != spec.expected_type
                            || actual.collation != spec.expected_collation
                            || actual.nullable != spec.nullable
                            || !actual.extra.is_empty()
                        {
                            errors.push(format!(
                                "{tname}.{}: deriva tipo/collation/nulabilidad (actual={:?}, esperado=({}, {:?}, nullable={}))",
                                spec.name,
                                actual,
                                spec.expected_type,
                                spec.expected_collation,
                                spec.nullable
                            ));
                        }
                    }
                }
            }

            for col_name in tcols.keys() {
                if !expected_set.contains(col_name.as_str()) {
                    errors.push(format!(
                        "{tname}.{col_name}: columna fuera de proyección autorizada"
                    ));
                }
            }
        }

        if !errors.is_empty() {
            return Err(SyncError::IntegrityValidationFailed(format!(
                "Deriva de esquema réplica '{}' contra manifest-v3.json: {}",
                schema,
                errors.join("; ")
            ))
            .into());
        }

        Ok(())
    }
}
