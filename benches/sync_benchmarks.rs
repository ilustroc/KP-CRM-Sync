#![allow(unused_imports)]

use kp_crm_sync::domain::hash::RowHasher;
use kp_crm_sync::domain::row::{DatabaseRow, RowValue};
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::reconciliation::comparator::RowComparator;
use rust_decimal::Decimal;
use std::str::FromStr;
use std::time::Instant;

fn generate_synthetic_row(id: u64, gestor: &str) -> DatabaseRow {
    let mut row = DatabaseRow::new();
    row.insert("id".into(), RowValue::Unsigned(id));
    row.insert("numdoc".into(), RowValue::Text(format!("{:08}", id)));
    row.insert("cuenta".into(), RowValue::Text(format!("CTA-{:06}", id)));
    row.insert(
        "nombre".into(),
        RowValue::Text(format!("CLIENTE PRUEBA {}", id)),
    );
    row.insert(
        "operacion".into(),
        RowValue::Text(format!("{:012}", id * 7)),
    );
    row.insert("entidad".into(), RowValue::Text("BANCO_TEST".into()));
    row.insert("producto".into(), RowValue::Text("PRESTAMO".into()));
    row.insert("cosecha".into(), RowValue::Text("2025-01".into()));
    row.insert("moneda".into(), RowValue::Text("PEN".into()));
    row.insert(
        "deuda_capital".into(),
        RowValue::Decimal(Decimal::from_str("12500.50").unwrap()),
    );
    row.insert(
        "deuda_total".into(),
        RowValue::Decimal(Decimal::from_str("13850.75").unwrap()),
    );
    row.insert("name".into(), RowValue::Text(gestor.into()));
    row
}

fn main() {
    println!("============================================================");
    println!("KP CRM SYNC V3 - BENCHMARKS DE RENDIMIENTO");
    println!("============================================================");

    let row_count = 100_000;
    println!(
        "\n[Benchmark 1] Generando {} filas sintéticas en memoria...",
        row_count
    );

    let start_gen = Instant::now();
    let mut rows_a = Vec::with_capacity(row_count);
    let mut rows_b = Vec::with_capacity(row_count);

    for i in 1..=row_count as u64 {
        rows_a.push(generate_synthetic_row(i, "Gestor Original"));
        // 5% de diferencias simuladas en la columna 'nombre'
        let mut row_b = generate_synthetic_row(i, "Gestor Original");
        if i % 20 == 0 {
            row_b.insert(
                "nombre".into(),
                RowValue::Text(format!("CLIENTE PRUEBA {} MODIFICADO", i)),
            );
        }
        rows_b.push(row_b);
    }
    let gen_duration = start_gen.elapsed();
    println!("  -> Tiempo de generación: {:.2?}", gen_duration);

    // Benchmark 2: Cálculo de Hash Canónico SHA-256
    println!(
        "\n[Benchmark 2] Calculando hash SHA-256 sobre {} filas...",
        row_count
    );
    let table = CrmTable::ClientesCuentas;
    let cols = table.replicated_columns();

    let start_hash = Instant::now();
    let mut hashes = Vec::with_capacity(row_count);
    for row in &rows_a {
        hashes.push(RowHasher::compute_hash(row, cols));
    }
    let hash_duration = start_hash.elapsed();
    let hash_ops_sec = (row_count as f64) / hash_duration.as_secs_f64();
    println!("  -> Tiempo total de hashing: {:.2?}", hash_duration);
    println!("  -> Rendimiento: {:.0} hashes/segundo", hash_ops_sec);

    // Benchmark 3: Comparación de filas (Detección de diferencias)
    println!("\n[Benchmark 3] Comparando {} pares de filas...", row_count);
    let start_cmp = Instant::now();
    let mut diff_count = 0;
    for i in 0..row_count {
        if let Some(_diff) = RowComparator::compare_rows(&rows_a[i], &rows_b[i], cols) {
            diff_count += 1;
        }
    }
    let cmp_duration = start_cmp.elapsed();
    let cmp_ops_sec = (row_count as f64) / cmp_duration.as_secs_f64();
    println!("  -> Tiempo total de comparación: {:.2?}", cmp_duration);
    println!("  -> Rendimiento: {:.0} comparaciones/segundo", cmp_ops_sec);
    println!("  -> Diferencias detectadas: {} (Esperado: 5%)", diff_count);

    // Benchmark 4: Evaluación de tamaños de lote teóricos
    println!("\n[Benchmark 4] Evaluación de latencia teórica por tamaño de lote:");
    let batch_sizes = [100, 250, 500, 1000];
    for &bs in &batch_sizes {
        let batches = row_count / bs;
        let time_per_batch_ms = (hash_duration.as_secs_f64() * 1000.0) / (batches as f64);
        println!(
            "  -> Lote {:<4} reg: {:<6} lotes totales | Tiempo CPU/lote: {:.3} ms",
            bs, batches, time_per_batch_ms
        );
    }

    println!("\n============================================================");
    println!("Benchmark completado con éxito.");
    println!("============================================================\n");
}
