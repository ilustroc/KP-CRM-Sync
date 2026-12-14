use crate::error::{DatabaseError, ReportError, Result};
use crate::reports::asignaciones_v2::{
    build_payment_columns_layout, excel_filename_for_period, mejor_gestion_header, normalize_label,
    previous_n_periods, PaymentColumnSpec,
};
use crate::reports::PeriodManager;
use chrono::{Datelike, NaiveDate};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_xlsxwriter::{ExcelDateTime, Format, Workbook};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, Row};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExcelExportSummary {
    pub periodo: u32,
    pub output_path: String,
    pub total_rows: u64,
    pub total_columns: usize,
    pub headers: Vec<String>,
    pub total_meta: Decimal,
    pub total_capital: Decimal,
    pub total_acum_pago: Decimal,
    pub elapsed_ms: u128,
}

/// Construye la lista exacta de encabezados oficiales del Excel de Asignación para `periodo`
/// (35 columnas base + columnas dinámicas de pagos + `ACUM_PAGO` + `ESTADO_PAGO`, sin `ID` ni `PERIODO`).
pub fn build_excel_headers(periodo: u32) -> Result<(Vec<String>, Vec<PaymentColumnSpec>)> {
    let mejor_mes = mejor_gestion_header(periodo)?;
    let pay_cols = build_payment_columns_layout(periodo)?;

    let mut headers = vec![
        "CADENA".to_string(),
        "FECHA_COMPRA".to_string(),
        "NRO_DOC_TIT".to_string(),
        "TITULAR".to_string(),
        "SIG_CLIT.".to_string(),
        "CANT._CTAS.".to_string(),
        "TIPO_MONTO".to_string(),
        "AÑO_CAST.".to_string(),
        "DPTO.".to_string(),
        "ZONA".to_string(),
        "R_KAPITAL".to_string(),
        "EDAD".to_string(),
        "SEXO".to_string(),
        "ESTADO CIVIL".to_string(),
        "SEGMENTO".to_string(),
        "SUBSEGMENTO".to_string(),
        "MC".to_string(),
        "SITUACION".to_string(),
        "MEJOR REACCION".to_string(),
        "ULTIMA GESTION".to_string(),
        mejor_mes,
        "CEL1".to_string(),
        "CEL2".to_string(),
        "CEL3".to_string(),
        "ORIGEN".to_string(),
        "ENTIDAD".to_string(),
        "COSECHA".to_string(),
        "CANAL".to_string(),
        "T_CANAL".to_string(),
        "GESTOR_ASIGNADO".to_string(),
        "NUEVO_GESTOR".to_string(),
        "META".to_string(),
        "CAPITAL".to_string(),
        "INTERES".to_string(),
        "DEUDA_TOTAL".to_string(),
    ];

    for pc in &pay_cols {
        headers.push(pc.header.clone());
    }
    headers.push("ACUM_PAGO".to_string());
    headers.push("ESTADO_PAGO".to_string());

    Ok((headers, pay_cols))
}

pub struct AsignacionesExcelExporter;

impl AsignacionesExcelExporter {
    /// Exporta la asignación mensual completa (todos los canales) a un archivo `.xlsx`
    /// utilizando escritura streaming de memoria constante (`add_worksheet_with_constant_memory`)
    /// y paginación secuencial por `ID` (`WHERE PERIODO = ? AND ID > ? ORDER BY ID ASC LIMIT 5000`)
    /// para operar con bajo consumo de RAM en VPS de 1 vCPU / 2 GB RAM.
    ///
    /// Resuelve dinámicamente:
    /// - `FECHA_COMPRA` desde `{replica_schema}.clientes_cuentas.fecha_compra` por `(entidad, cosecha)`
    /// - `DEPARTAMENTO` (columna física real de producción)
    /// - `MEJOR_GESTION_<MES_ANTERIOR>` si existe en `asignaciones`, con fallback a `MEJOR_GESTION_NOVIEMBRE` o `NULL`.
    pub async fn export_period(
        target_pool: &MySqlPool,
        replica_schema: &str,
        reports_db: &str,
        periodo: u32,
        output_path: Option<&Path>,
    ) -> Result<ExcelExportSummary> {
        let start = Instant::now();
        if !PeriodManager::is_valid_yyyymm(periodo) {
            return Err(ReportError::InvalidPeriod(periodo).into());
        }

        let (headers, pay_cols) = build_excel_headers(periodo)?;
        let final_path: PathBuf = match output_path {
            Some(p) => p.to_path_buf(),
            None => PathBuf::from(excel_filename_for_period(periodo)?),
        };
        if let Some(parent) = final_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        // Precargar `fecha_compra` por (ENTIDAD, COSECHA) desde `{replica_schema}.clientes_cuentas`
        let fc_rows = sqlx::query(&format!(
            "SELECT COALESCE(entidad, '') AS ent, COALESCE(cosecha, '') AS cos, MIN(fecha_compra) AS fc \
             FROM `{replica_schema}`.`clientes_cuentas` \
             WHERE fecha_compra IS NOT NULL \
             GROUP BY COALESCE(entidad, ''), COALESCE(cosecha, '')"
        ))
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{replica_schema}.clientes_cuentas fecha_compra lookup"),
            source: e,
        })?;
        let mut fecha_compra_map: HashMap<(String, String), NaiveDate> =
            HashMap::with_capacity(fc_rows.len());
        for r in fc_rows {
            let ent: String = r.get("ent");
            let cos: String = r.get("cos");
            if let Some(fc) = r.try_get::<Option<NaiveDate>, _>("fc").ok().flatten() {
                fecha_compra_map.insert((normalize_label(&ent), normalize_label(&cos)), fc);
            }
        }

        // Detectar columna física disponible para `MEJOR GESTION <MES_ANTERIOR>`
        let prev_period = previous_n_periods(periodo, 1)?[0];
        let prev_month_name = [
            "ENERO",
            "FEBRERO",
            "MARZO",
            "ABRIL",
            "MAYO",
            "JUNIO",
            "JULIO",
            "AGOSTO",
            "SEPTIEMBRE",
            "OCTUBRE",
            "NOVIEMBRE",
            "DICIEMBRE",
        ][((prev_period % 100) - 1) as usize];
        let desired_mg_col = format!("MEJOR_GESTION_{prev_month_name}");
        let available_cols: Vec<String> = sqlx::query_scalar(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'asignaciones'",
        )
        .bind(reports_db)
        .fetch_all(target_pool)
        .await
        .map_err(|e| DatabaseError::QueryFailed {
            target: format!("{reports_db}.asignaciones columns inspect"),
            source: e,
        })?;
        let has_col = |name: &str| available_cols.iter().any(|c| c.eq_ignore_ascii_case(name));
        let mg_select_expr = if has_col(&desired_mg_col) {
            format!("`{desired_mg_col}` AS MEJOR_GESTION_MES")
        } else if has_col("MEJOR_GESTION_NOVIEMBRE") {
            "`MEJOR_GESTION_NOVIEMBRE` AS MEJOR_GESTION_MES".to_string()
        } else if has_col("MEJOR_GESTION_MES") {
            "`MEJOR_GESTION_MES` AS MEJOR_GESTION_MES".to_string()
        } else {
            "CAST(NULL AS CHAR(150)) AS MEJOR_GESTION_MES".to_string()
        };

        let mut workbook = Workbook::new();
        let worksheet = workbook
            .add_worksheet_with_constant_memory()
            .map_err(|e| ReportError::ExecutionFailed(format!("Error creando hoja Excel: {e}")))?;
        worksheet.set_name("ASIGNACION").map_err(|e| {
            ReportError::ExecutionFailed(format!("Error nombrando hoja Excel: {e}"))
        })?;

        let header_fmt = Format::new().set_bold();
        let date_fmt = Format::new().set_num_format("dd/mm/yyyy");
        let money_fmt = Format::new().set_num_format("#,##0.00");
        let int_fmt = Format::new().set_num_format("0");
        let text_fmt = Format::new().set_num_format("@");

        for (col_idx, title) in headers.iter().enumerate() {
            worksheet
                .write_string_with_format(0, col_idx as u16, title, &header_fmt)
                .map_err(|e| {
                    ReportError::ExecutionFailed(format!("Error escribiendo encabezado Excel: {e}"))
                })?;
        }

        let mut last_id: u64 = 0;
        let mut row_num: u32 = 1;
        let mut total_meta = Decimal::ZERO;
        let mut total_capital = Decimal::ZERO;
        let mut total_acum_pago = Decimal::ZERO;

        loop {
            let batch = sqlx::query(&format!(
                "SELECT \
                     ID, CADENA, DOCUMENTO, TITULAR, FLG_CLIENTES, FLG_CUENTAS, \
                     TIPO_MONTO, ANIO_CASTIGO, DEPARTAMENTO, ZONA, R_KAPITAL, EDAD, SEXO, ESTADO_CIVIL, \
                     SEGMENTO, SUBSEGMENTO, MC, SITUACION, MEJOR_REACCION, ULTIMA_GESTION, \
                     {mg_select_expr}, CEL1, CEL2, CEL3, ORIGEN, ENTIDAD, COSECHA, \
                     CANAL, T_CANAL, GESTOR_ASIGNADO, NUEVO_GESTOR, META, DEUDA_CAPITAL, \
                     INTERES, DEUDA_TOTAL, ACUM_PAGO, ESTADO_PAGO \
                 FROM `{reports_db}`.`asignaciones` \
                 WHERE PERIODO = ? AND ID > ? \
                 ORDER BY ID ASC LIMIT 5000"
            ))
            .bind(periodo)
            .bind(last_id)
            .fetch_all(target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones export batch"),
                source: e,
            })?;

            if batch.is_empty() {
                break;
            }

            let min_id: u64 = batch.first().unwrap().get("ID");
            let max_id: u64 = batch.last().unwrap().get("ID");
            last_id = max_id;

            // Cargar pagos históricos normalizados solo para el bloque de IDs actual
            let hist_rows = sqlx::query(&format!(
                "SELECT REPORTE_ID, PERIODO_PAGO, MONTO \
                 FROM `{reports_db}`.`asignaciones_pagos_historicos` \
                 WHERE PERIODO = ? AND REPORTE_ID BETWEEN ? AND ?"
            ))
            .bind(periodo)
            .bind(min_id)
            .bind(max_id)
            .fetch_all(target_pool)
            .await
            .map_err(|e| DatabaseError::QueryFailed {
                target: format!("{reports_db}.asignaciones_pagos_historicos export batch"),
                source: e,
            })?;

            let mut pay_by_rep: HashMap<u64, Vec<(u32, Decimal)>> = HashMap::new();
            for hr in hist_rows {
                let rid: u64 = hr.get("REPORTE_ID");
                let pp: u32 = hr
                    .try_get::<i32, _>("PERIODO_PAGO")
                    .map(|v| v as u32)
                    .or_else(|_| hr.try_get::<u32, _>("PERIODO_PAGO"))
                    .unwrap_or(0);
                let m: Decimal = hr.get("MONTO");
                pay_by_rep.entry(rid).or_default().push((pp, m));
            }

            for r in batch {
                let rid: u64 = r.get("ID");
                let cadena: Option<String> = r.try_get("CADENA").ok().flatten();
                let entidad: Option<String> = r.try_get("ENTIDAD").ok().flatten();
                let cosecha: Option<String> = r.try_get("COSECHA").ok().flatten();
                let fecha_compra: Option<NaiveDate> = fecha_compra_map
                    .get(&(
                        normalize_label(entidad.as_deref().unwrap_or("")),
                        normalize_label(cosecha.as_deref().unwrap_or("")),
                    ))
                    .copied();
                let documento: String = r.get("DOCUMENTO");
                let titular: Option<String> = r.try_get("TITULAR").ok().flatten();
                let flg_clientes: i32 = r
                    .try_get::<u8, _>("FLG_CLIENTES")
                    .map(i32::from)
                    .or_else(|_| r.try_get::<i32, _>("FLG_CLIENTES"))
                    .unwrap_or(1);
                let flg_cuentas: i32 = r
                    .try_get::<u8, _>("FLG_CUENTAS")
                    .map(i32::from)
                    .or_else(|_| r.try_get::<i32, _>("FLG_CUENTAS"))
                    .unwrap_or(1);
                let tipo_monto: Option<String> = r.try_get("TIPO_MONTO").ok().flatten();
                let anio_castigo: Option<i32> = r
                    .try_get::<Option<u16>, _>("ANIO_CASTIGO")
                    .ok()
                    .flatten()
                    .map(i32::from)
                    .or_else(|| {
                        r.try_get::<Option<i16>, _>("ANIO_CASTIGO")
                            .ok()
                            .flatten()
                            .map(i32::from)
                    });
                let dpto: Option<String> = r.try_get("DEPARTAMENTO").ok().flatten();
                let zona: Option<String> = r.try_get("ZONA").ok().flatten();
                let r_kapital: Option<String> = r.try_get("R_KAPITAL").ok().flatten();
                let edad: Option<i32> = r
                    .try_get::<Option<u8>, _>("EDAD")
                    .ok()
                    .flatten()
                    .map(i32::from)
                    .or_else(|| {
                        r.try_get::<Option<i16>, _>("EDAD")
                            .ok()
                            .flatten()
                            .map(i32::from)
                    });
                let sexo: Option<String> = r.try_get("SEXO").ok().flatten();
                let estado_civil: Option<String> = r.try_get("ESTADO_CIVIL").ok().flatten();
                let segmento: Option<String> = r.try_get("SEGMENTO").ok().flatten();
                let subsegmento: Option<String> = r.try_get("SUBSEGMENTO").ok().flatten();
                let mc: Option<String> = r.try_get("MC").ok().flatten();
                let situacion: Option<String> = r.try_get("SITUACION").ok().flatten();
                let mejor_reaccion: Option<String> = r.try_get("MEJOR_REACCION").ok().flatten();
                let ultima_gestion: Option<String> = r.try_get("ULTIMA_GESTION").ok().flatten();
                let mejor_gestion_mes: Option<String> =
                    r.try_get("MEJOR_GESTION_MES").ok().flatten();
                let cel1: Option<String> = r.try_get("CEL1").ok().flatten();
                let cel2: Option<String> = r.try_get("CEL2").ok().flatten();
                let cel3: Option<String> = r.try_get("CEL3").ok().flatten();
                let origen: Option<String> = r.try_get("ORIGEN").ok().flatten();
                let canal: Option<String> = r.try_get("CANAL").ok().flatten();
                let t_canal: Option<String> = r.try_get("T_CANAL").ok().flatten();
                let gestor_asignado: String = r.get("GESTOR_ASIGNADO");
                let nuevo_gestor: Option<String> = r.try_get("NUEVO_GESTOR").ok().flatten();
                let meta: Decimal = r.try_get("META").unwrap_or_default();
                let capital: Decimal = r.try_get("DEUDA_CAPITAL").unwrap_or_default();
                let interes: Decimal = r.try_get("INTERES").unwrap_or_default();
                let deuda_total: Decimal = r.try_get("DEUDA_TOTAL").unwrap_or_default();
                let estado_pago: String = r
                    .try_get::<Option<String>, _>("ESTADO_PAGO")
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "SINPAGOS".to_string());

                total_meta += meta;
                total_capital += capital;

                let mut col: u16 = 0;
                write_opt_str(worksheet, row_num, col, cadena.as_deref(), None)?;
                col += 1;

                if let Some(fc) = fecha_compra {
                    let edt =
                        ExcelDateTime::from_ymd(fc.year() as u16, fc.month() as u8, fc.day() as u8)
                            .map_err(|e| {
                                ReportError::ExecutionFailed(format!(
                                    "Fecha Excel inválida {fc}: {e}"
                                ))
                            })?;
                    worksheet
                        .write_datetime_with_format(row_num, col, &edt, &date_fmt)
                        .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                }
                col += 1;

                // Documento siempre como texto para preservar ceros iniciales
                worksheet
                    .write_string_with_format(row_num, col, &documento, &text_fmt)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                col += 1;

                write_opt_str(worksheet, row_num, col, titular.as_deref(), None)?;
                col += 1;
                worksheet
                    .write_number_with_format(row_num, col, f64::from(flg_clientes), &int_fmt)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                col += 1;
                worksheet
                    .write_number_with_format(row_num, col, f64::from(flg_cuentas), &int_fmt)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                col += 1;
                write_opt_str(worksheet, row_num, col, tipo_monto.as_deref(), None)?;
                col += 1;
                if let Some(ac) = anio_castigo {
                    worksheet
                        .write_number_with_format(row_num, col, f64::from(ac), &int_fmt)
                        .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                }
                col += 1;
                write_opt_str(worksheet, row_num, col, dpto.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, zona.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, r_kapital.as_deref(), None)?;
                col += 1;
                if let Some(ed) = edad {
                    worksheet
                        .write_number_with_format(row_num, col, f64::from(ed), &int_fmt)
                        .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                }
                col += 1;
                write_opt_str(worksheet, row_num, col, sexo.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, estado_civil.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, segmento.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, subsegmento.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, mc.as_deref().or(Some("SG")), None)?;
                col += 1;
                write_opt_str(
                    worksheet,
                    row_num,
                    col,
                    situacion.as_deref().or(Some("SIN GESTION")),
                    None,
                )?;
                col += 1;
                write_opt_str(
                    worksheet,
                    row_num,
                    col,
                    mejor_reaccion.as_deref().or(Some("SIN GESTION")),
                    None,
                )?;
                col += 1;
                write_opt_str(
                    worksheet,
                    row_num,
                    col,
                    ultima_gestion.as_deref().or(Some("SIN GESTION")),
                    None,
                )?;
                col += 1;
                write_opt_str(
                    worksheet,
                    row_num,
                    col,
                    mejor_gestion_mes.as_deref().or(Some("SIN GESTION")),
                    None,
                )?;
                col += 1;

                // Teléfonos siempre como texto
                write_opt_str(worksheet, row_num, col, cel1.as_deref(), Some(&text_fmt))?;
                col += 1;
                write_opt_str(worksheet, row_num, col, cel2.as_deref(), Some(&text_fmt))?;
                col += 1;
                write_opt_str(worksheet, row_num, col, cel3.as_deref(), Some(&text_fmt))?;
                col += 1;

                write_opt_str(worksheet, row_num, col, origen.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, entidad.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, cosecha.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, canal.as_deref(), None)?;
                col += 1;
                write_opt_str(worksheet, row_num, col, t_canal.as_deref(), None)?;
                col += 1;
                worksheet
                    .write_string(row_num, col, &gestor_asignado)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                col += 1;
                write_opt_str(
                    worksheet,
                    row_num,
                    col,
                    nuevo_gestor.as_deref().or(Some(gestor_asignado.as_str())),
                    None,
                )?;
                col += 1;

                for amount in [meta, capital, interes, deuda_total] {
                    worksheet
                        .write_number_with_format(
                            row_num,
                            col,
                            amount.round_dp(2).to_f64().unwrap_or(0.0),
                            &money_fmt,
                        )
                        .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                    col += 1;
                }

                // Columnas dinámicas de pagos mutuamente excluyentes + ACUM_PAGO exacto
                let rep_payments = pay_by_rep.get(&rid);
                let mut visible_sum = Decimal::ZERO;
                for spec in &pay_cols {
                    let bucket_sum: Decimal = rep_payments
                        .map(|list| {
                            list.iter()
                                .filter(|(pp, _)| spec.matches_period(*pp))
                                .map(|(_, m)| *m)
                                .sum()
                        })
                        .unwrap_or(Decimal::ZERO);
                    visible_sum += bucket_sum;
                    worksheet
                        .write_number_with_format(
                            row_num,
                            col,
                            bucket_sum.round_dp(2).to_f64().unwrap_or(0.0),
                            &money_fmt,
                        )
                        .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                    col += 1;
                }

                total_acum_pago += visible_sum;
                worksheet
                    .write_number_with_format(
                        row_num,
                        col,
                        visible_sum.round_dp(2).to_f64().unwrap_or(0.0),
                        &money_fmt,
                    )
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                col += 1;

                worksheet
                    .write_string(row_num, col, &estado_pago)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;

                row_num += 1;
            }
        }

        // Inmovilizar fila de encabezados y habilitar autofiltro sobre toda la tabla
        worksheet
            .set_freeze_panes(1, 0)
            .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
        let last_row = row_num.saturating_sub(1);
        let last_col = (headers.len().saturating_sub(1)) as u16;
        worksheet
            .autofilter(0, 0, last_row, last_col)
            .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;

        workbook
            .save(&final_path)
            .map_err(|e| ReportError::ExecutionFailed(format!("Error guardando Excel: {e}")))?;

        Ok(ExcelExportSummary {
            periodo,
            output_path: final_path.to_string_lossy().to_string(),
            total_rows: u64::from(row_num.saturating_sub(1)),
            total_columns: headers.len(),
            headers,
            total_meta,
            total_capital,
            total_acum_pago,
            elapsed_ms: start.elapsed().as_millis(),
        })
    }

    /// Benchmark de exportación streaming en memoria constante (`add_worksheet_with_constant_memory`)
    /// para validar consumo real de RAM y tiempo con volumen productivo (238,712 filas × 51 columnas).
    pub fn export_synthetic_constant_memory_benchmark(
        output_path: &Path,
        periodo: u32,
        row_count: u32,
    ) -> Result<ExcelExportSummary> {
        let start = Instant::now();
        let (headers, pay_cols) = build_excel_headers(periodo)?;
        if let Some(parent) = output_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        let mut workbook = Workbook::new();
        let worksheet = workbook
            .add_worksheet_with_constant_memory()
            .map_err(|e| ReportError::ExecutionFailed(format!("Error creando hoja Excel: {e}")))?;
        worksheet.set_name("ASIGNACION").map_err(|e| {
            ReportError::ExecutionFailed(format!("Error nombrando hoja Excel: {e}"))
        })?;

        let header_fmt = Format::new().set_bold();
        let date_fmt = Format::new().set_num_format("dd/mm/yyyy");
        let money_fmt = Format::new().set_num_format("#,##0.00");
        let int_fmt = Format::new().set_num_format("0");
        let text_fmt = Format::new().set_num_format("@");

        for (col_idx, title) in headers.iter().enumerate() {
            worksheet
                .write_string_with_format(0, col_idx as u16, title, &header_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
        }

        let sample_date = ExcelDateTime::from_ymd(2024, 6, 15)
            .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
        let mut total_meta = Decimal::ZERO;
        let mut total_capital = Decimal::ZERO;
        let mut total_acum_pago = Decimal::ZERO;
        let row_meta = Decimal::new(15025, 2);
        let row_cap = Decimal::new(375925, 2);
        let row_pay = Decimal::new(50000, 2);

        for r_idx in 1..=row_count {
            let mut col: u16 = 0;
            let doc = format!("{:08}", r_idx);
            let cadena = format!("{doc}-MIBANCO-MIBANCO1");
            worksheet
                .write_string(r_idx, col, &cadena)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_datetime_with_format(r_idx, col, &sample_date, &date_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string_with_format(r_idx, col, &doc, &text_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "CLIENTE BENCHMARK")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_number_with_format(r_idx, col, 1.0, &int_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_number_with_format(r_idx, col, 1.0, &int_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "MEDIANO")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_number_with_format(r_idx, col, 2022.0, &int_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "LIMA")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "LIMA METROPOLITANA")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "1001-5000")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_number_with_format(r_idx, col, 38.0, &int_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "M")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "SOLTERO")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            // SEGMENTO, SUBSEGMENTO = NULL (empty)
            col += 2;
            worksheet
                .write_string(r_idx, col, "CD+")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "VIENEN PAGANDO")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "NEGOCIACION")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "NEGOCIACION")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "NEGOCIACION")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string_with_format(r_idx, col, "999888777", &text_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            // CEL2, CEL3 empty
            col += 2;
            worksheet
                .write_string(r_idx, col, "CARTERA")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "MIBANCO")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "MIBANCO1")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "INTERNO")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "KP INVEST")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "Akemy Flores")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "Akemy Flores")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;

            for val in [150.25_f64, 3759.25_f64, 120.0_f64, 3879.25_f64] {
                worksheet
                    .write_number_with_format(r_idx, col, val, &money_fmt)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                col += 1;
            }

            for idx in 0..pay_cols.len() {
                let v = if idx + 1 == pay_cols.len() {
                    500.0
                } else {
                    0.0
                };
                worksheet
                    .write_number_with_format(r_idx, col, v, &money_fmt)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
                col += 1;
            }
            worksheet
                .write_number_with_format(r_idx, col, 500.0, &money_fmt)
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
            col += 1;
            worksheet
                .write_string(r_idx, col, "NOV26")
                .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;

            total_meta += row_meta;
            total_capital += row_cap;
            total_acum_pago += row_pay;
        }

        worksheet
            .set_freeze_panes(1, 0)
            .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;
        let last_col = (headers.len().saturating_sub(1)) as u16;
        worksheet
            .autofilter(0, 0, row_count, last_col)
            .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?;

        workbook
            .save(output_path)
            .map_err(|e| ReportError::ExecutionFailed(format!("Error guardando Excel: {e}")))?;

        Ok(ExcelExportSummary {
            periodo,
            output_path: output_path.to_string_lossy().to_string(),
            total_rows: u64::from(row_count),
            total_columns: headers.len(),
            headers,
            total_meta,
            total_capital,
            total_acum_pago,
            elapsed_ms: start.elapsed().as_millis(),
        })
    }
}

fn write_opt_str(
    worksheet: &mut rust_xlsxwriter::Worksheet,
    row: u32,
    col: u16,
    val: Option<&str>,
    fmt: Option<&Format>,
) -> Result<()> {
    if let Some(s) = val {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            match fmt {
                Some(f) => worksheet
                    .write_string_with_format(row, col, trimmed, f)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?,
                None => worksheet
                    .write_string(row, col, trimmed)
                    .map_err(|e| ReportError::ExecutionFailed(e.to_string()))?,
            };
        }
    }
    Ok(())
}
