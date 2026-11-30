use chrono::NaiveDate;
use kp_crm_sync::domain::hash::RowHasher;
use kp_crm_sync::domain::row::{DatabaseRow, RowValue};
use kp_crm_sync::domain::table::CrmTable;
use rust_decimal::Decimal;
use std::str::FromStr;

#[test]
fn ack_batch_rejects_partial_duplicate_and_mismatched_responses() {
    use kp_crm_sync::cdc::ack_batch::{validate_response, AckBatchItem};
    use kp_crm_sync::cdc::contract::CdcRecord;
    let r = CdcRecord {
        tabla: "users".into(),
        fila_id: u64::MAX,
        revision: uuid::Uuid::new_v4().to_string(),
        fecha_utc: chrono::Utc::now(),
    };
    let epoch = uuid::Uuid::new_v4().to_string();
    let item = AckBatchItem {
        contract_version: 2,
        idx: 1,
        epoch: epoch.clone(),
        tabla: r.tabla.clone(),
        fila_id: r.fila_id.to_string(),
        revision: r.revision.clone(),
        status: "confirmed".into(),
        current_revision: Some(r.revision.clone()),
    };
    assert!(validate_response(
        &epoch,
        std::slice::from_ref(&r),
        std::slice::from_ref(&item)
    )
    .is_ok());
    assert!(validate_response(&epoch, std::slice::from_ref(&r), &[]).is_err());
    for field in 0..8 {
        let mut wrong = item.clone();
        match field {
            0 => wrong.epoch = "different".into(),
            1 => wrong.tabla = "clientes_cuentas".into(),
            2 => wrong.fila_id = "18446744073709551614".into(),
            3 => wrong.revision = "different".into(),
            4 => wrong.idx = 0,
            5 => wrong.contract_version = 1,
            6 => wrong.status = "unknown".into(),
            _ => wrong.current_revision = None,
        }
        assert!(validate_response(&epoch, std::slice::from_ref(&r), &[wrong]).is_err());
    }
    assert!(validate_response(&epoch, &[r.clone(), r], &[item.clone(), item]).is_err());
}

#[tokio::test]
async fn opt_metrics_count_failed_operations_and_isolate_tasks() {
    use kp_crm_sync::metrics::collector::{new_stage_metrics, StageTimer, STAGES};
    let metrics = new_stage_metrics();
    STAGES
        .scope(metrics.clone(), async {
            let result: Result<(), ()> = async {
                let _timer = StageTimer::start("remote_ack", 1);
                Err(())
            }
            .await;
            assert!(result.is_err());
            tokio::spawn(async {
                let _timer = StageTimer::start("remote_ack", 100);
            })
            .await
            .unwrap();
        })
        .await;
    assert_eq!(metrics.lock().unwrap()["remote_ack"].queries, 1);
}

#[test]
fn test_table_metadata_users_security() {
    let users_table = CrmTable::Users;
    let columns = users_table.replicated_columns();

    // Regla crítica de seguridad: no replicar passwords, remember_token ni tokens
    assert!(
        !columns.contains(&"password"),
        "SEGURIDAD: 'password' NUNCA debe estar en la lista de columnas de réplica"
    );
    assert!(
        !columns.contains(&"remember_token"),
        "SEGURIDAD: 'remember_token' NUNCA debe estar en la lista de columnas de réplica"
    );
    assert!(
        columns.contains(&"name"),
        "La columna 'name' de usuarios debe replicarse para soporte de gestores"
    );
}

#[test]
fn test_row_leading_zeros_preservation() {
    let mut row = DatabaseRow::new();
    let numdoc_with_zeros = "00045678";
    let operacion_with_zeros = "000000123456";

    row.insert("numdoc".into(), RowValue::Text(numdoc_with_zeros.into()));
    row.insert(
        "operacion".into(),
        RowValue::Text(operacion_with_zeros.into()),
    );

    assert_eq!(
        row.get_string("numdoc"),
        Some(numdoc_with_zeros.into()),
        "Los ceros iniciales de numdoc deben preservarse exactamente"
    );
    assert_eq!(
        row.get_string("operacion"),
        Some(operacion_with_zeros.into()),
        "Los ceros iniciales de operacion deben preservarse exactamente"
    );
}

#[test]
fn test_decimal_monetary_exactness() {
    let dec_str = "125430.75";
    let dec = Decimal::from_str(dec_str).expect("Debe parsear decimal");

    let mut row = DatabaseRow::new();
    row.insert("deuda_capital".into(), RowValue::Decimal(dec));

    let retrieved = row.get("deuda_capital").unwrap();
    assert_eq!(
        retrieved.to_canonical_string(),
        "125430.75",
        "La precisión monetaria de DECIMAL no debe perder decimales"
    );
}

#[test]
fn test_unicode_preservation() {
    let mut row = DatabaseRow::new();
    let unicode_text = "José María Peña & Consorcio Perú S.A.C. — Gestión #1";

    row.insert("nombre".into(), RowValue::Text(unicode_text.into()));

    assert_eq!(
        row.get_string("nombre"),
        Some(unicode_text.into()),
        "Caracteres Unicode (tildes, eñes, guiones, símbolos) deben preservarse íntegros"
    );
}

#[test]
fn test_hash_collision_prevention() {
    let mut row_a = DatabaseRow::new();
    row_a.insert("campo1".into(), RowValue::Null);
    row_a.insert("campo2".into(), RowValue::Text("valor".into()));

    let mut row_b = DatabaseRow::new();
    row_b.insert("campo1".into(), RowValue::Text("".into()));
    row_b.insert("campo2".into(), RowValue::Text("valor".into()));

    let cols = ["campo1", "campo2"];
    let hash_a = RowHasher::compute_hash(&row_a, &cols);
    let hash_b = RowHasher::compute_hash(&row_b, &cols);

    assert_ne!(
        hash_a, hash_b,
        "NULL y cadena vacía '' deben producir hashes estrictamente diferentes"
    );
}

#[test]
fn test_date_formatting_consistency() {
    let date = NaiveDate::from_ymd_opt(2026, 11, 27).unwrap();
    let val = RowValue::Date(date);

    assert_eq!(val.to_canonical_string(), "2026-11-27");
}

#[test]
fn test_scope_extraction() {
    let mut row = DatabaseRow::new();
    row.insert("numdoc".into(), RowValue::Text("00123456".into()));
    row.insert("operacion".into(), RowValue::Text("000987654321".into()));
    row.insert("entidad".into(), RowValue::Text("BANCO_ALFA".into()));
    row.insert("cosecha".into(), RowValue::Text("2025-01".into()));
    row.insert("name".into(), RowValue::Text("Carlos Asesor".into()));

    let scope = row.extract_scope();

    assert_eq!(scope["numdoc"], "00123456");
    assert_eq!(scope["operacion"], "000987654321");
    assert_eq!(scope["entidad"], "BANCO_ALFA");
    assert_eq!(scope["cosecha"], "2025-01");
    assert_eq!(scope["name"], "Carlos Asesor");
}
