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

#[test]
fn rust16_manifest_exact_16_tables_194_columns_and_exclusions() {
    use kp_crm_sync::domain::manifest::{
        ManifestV3, EXPECTED_REPLICA_DUMP_SHA256, EXPECTED_SOURCE_DUMP_SHA256,
    };
    let manifest = ManifestV3::get();
    assert_eq!(manifest.raw.version, 3);
    assert_eq!(manifest.raw.source_sha256, EXPECTED_SOURCE_DUMP_SHA256);
    assert_eq!(manifest.raw.replica_sha256, EXPECTED_REPLICA_DUMP_SHA256);
    assert_eq!(manifest.ordered_tables.len(), 18);
    assert_eq!(manifest.raw.relationships.len(), 17);

    let total_cols: usize = manifest
        .ordered_tables
        .iter()
        .map(|t| {
            let mut rust_cols: Vec<&str> = t.replicated_columns().to_vec();
            let specs = manifest.columns_for(*t);
            let mut spec_names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
            let count = rust_cols.len();
            assert_eq!(
                rust_cols[0],
                manifest.raw.tables[t.table_name()].key.column.as_str()
            );
            rust_cols.sort_unstable();
            spec_names.sort_unstable();
            assert_eq!(
                rust_cols,
                spec_names,
                "Proyección exacta difiere de manifest-v3.json para {}",
                t.table_name()
            );
            count
        })
        .sum();
    assert_eq!(
        total_cols, 211,
        "Deben autorizarse exactamente 211 columnas (18 tablas, incluyendo users.email, fondos y cosechas_fondos)"
    );

    // Validar orden topológico estricto padre -> hija para fondos -> cosechas_fondos
    assert!(
        CrmTable::Fondos.dependency_order() < CrmTable::CosechasFondos.dependency_order(),
        "fondos (padre) debe preceder estrictamente a cosechas_fondos (hija)"
    );
    let fk_fondos = manifest
        .outgoing(CrmTable::CosechasFondos)
        .iter()
        .find(|r| r.name == "cosechas_fondos_fondo_id_foreign")
        .expect("Falta relación FK cosechas_fondos_fondo_id_foreign en manifest-v3.json");
    assert_eq!(fk_fondos.parent, "fondos");
    assert_eq!(fk_fondos.column, "fondo_id");
    assert_eq!(fk_fondos.on_delete, "RESTRICT");
    assert_eq!(fk_fondos.on_update, "CASCADE");

    for (tbl, excluded) in &manifest.raw.excluded_columns {
        let t = CrmTable::from_name(tbl).unwrap();
        let cols = t.replicated_columns();
        for ex in excluded {
            assert!(
                !cols.contains(&ex.as_str()),
                "Columna excluida '{}.{}' presente en proyección",
                tbl,
                ex
            );
        }
    }
    for ex_table in &manifest.raw.excluded_tables {
        assert!(
            CrmTable::from_name(ex_table).is_none(),
            "Tabla excluida '{}' no debe autorizarse",
            ex_table
        );
    }
}

#[test]
fn rust16_cdc_key_validation_and_lossless_text_identity() {
    use kp_crm_sync::domain::key::CdcKey;

    assert!(CdcKey::parse_and_validate(CrmTable::Migrations, "uint", "0").is_ok());
    assert!(CdcKey::parse_and_validate(CrmTable::Migrations, "uint", "4294967295").is_ok());
    assert!(CdcKey::parse_and_validate(CrmTable::Migrations, "uint", "4294967296").is_err());
    assert!(CdcKey::parse_and_validate(CrmTable::Users, "uint", "0001").is_err());
    assert!(
        CdcKey::parse_and_validate(CrmTable::CcdArchivos, "uint", "18446744073709551615").is_ok()
    );
    assert!(
        CdcKey::parse_and_validate(CrmTable::CcdArchivos, "uint", "18446744073709551616").is_err()
    );
    assert!(CdcKey::parse_and_validate(CrmTable::Users, "text", "1").is_err());

    let a = CdcKey::parse_and_validate(CrmTable::Notifications, "text", "Avisó-😀").unwrap();
    let b = CdcKey::parse_and_validate(CrmTable::Notifications, "text", "AVISO-😀").unwrap();
    assert_ne!(a, b, "Identidades text deben ser exactas por bytes");
    assert!(CdcKey::parse_and_validate(CrmTable::Notifications, "text", "abc ").is_err());
    assert!(CdcKey::parse_and_validate(CrmTable::Notifications, "text", "").is_err());
    assert!(CdcKey::parse_and_validate(CrmTable::Notifications, "uint", "1").is_err());
}

#[test]
fn rust16_spec_row_digest_preserves_decimal_json_null_and_leading_zeros() {
    use chrono::TimeZone;
    use kp_crm_sync::domain::manifest::{compute_spec_row_digest, TableDigestAccumulator};

    let mut row1 = DatabaseRow::new();
    for &c in CrmTable::ClientesCuentas.replicated_columns() {
        row1.insert(c.to_string(), RowValue::Null);
    }
    row1.insert("id".into(), RowValue::Unsigned(101));
    row1.insert("numdoc".into(), RowValue::Text("00012345".into()));
    row1.insert("operacion".into(), RowValue::Text("000007".into()));
    row1.insert(
        "deuda_total".into(),
        RowValue::Decimal(Decimal::from_str("9999999999999999.98").unwrap()),
    );
    row1.insert(
        "deuda_capital".into(),
        RowValue::Decimal(Decimal::from_str("12.3").unwrap()),
    );
    row1.insert(
        "fecha_compra".into(),
        RowValue::Date(NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()),
    );
    row1.insert(
        "created_at".into(),
        RowValue::DateTime(chrono::Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap()),
    );

    let mut row2 = row1.clone();
    row2.insert(
        "deuda_capital".into(),
        RowValue::Decimal(Decimal::from_str("12.30").unwrap()),
    );
    let d1 = compute_spec_row_digest(CrmTable::ClientesCuentas, &row1).unwrap();
    let d2 = compute_spec_row_digest(CrmTable::ClientesCuentas, &row2).unwrap();
    assert_eq!(d1, d2, "DECIMAL de escala fija debe coincidir 12.3 y 12.30");

    let mut row_float = row1.clone();
    row_float.insert("deuda_total".into(), RowValue::Float(12.3));
    assert!(compute_spec_row_digest(CrmTable::ClientesCuentas, &row_float).is_err());

    let mut run_a = DatabaseRow::new();
    for &c in CrmTable::CcdAssociationRuns.replicated_columns() {
        run_a.insert(c.to_string(), RowValue::Null);
    }
    run_a.insert("id".into(), RowValue::Unsigned(1));
    run_a.insert(
        "execution_id".into(),
        RowValue::Text("00000000-0000-0000-0000-000000000001".into()),
    );
    run_a.insert("mode".into(), RowValue::Text("preview".into()));
    run_a.insert("status".into(), RowValue::Text("running".into()));
    run_a.insert(
        "filters".into(),
        RowValue::Text(r#"{ "id": "0007" }"#.into()),
    );
    run_a.insert("batch_size".into(), RowValue::Unsigned(10));
    for c in [
        "last_ccd_id",
        "processed",
        "eligible",
        "confirmed",
        "already_confirmed",
        "not_eligible",
        "reviews",
        "conflicts",
        "errors",
        "last_query_count",
        "peak_memory_bytes",
    ] {
        run_a.insert(c.into(), RowValue::Unsigned(0));
    }
    run_a.insert(
        "elapsed_seconds".into(),
        RowValue::Decimal(Decimal::from_str("0.000").unwrap()),
    );
    run_a.insert(
        "documents_per_second".into(),
        RowValue::Decimal(Decimal::from_str("0.0000").unwrap()),
    );
    run_a.insert(
        "started_at".into(),
        RowValue::DateTime(chrono::Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap()),
    );

    let mut run_b = run_a.clone();
    run_b.insert("filters".into(), RowValue::Text(r#"{"id":"0007"}"#.into()));
    assert_ne!(
        compute_spec_row_digest(CrmTable::CcdAssociationRuns, &run_a).unwrap(),
        compute_spec_row_digest(CrmTable::CcdAssociationRuns, &run_b).unwrap(),
        "JSON como texto debe conservar bytes exactos sin reserializar"
    );

    let mut acc1 = TableDigestAccumulator::new();
    acc1.push_row_digest(&d1);
    let (cnt, hex_digest) = acc1.finish_hex();
    assert_eq!(cnt, 1);
    assert_eq!(hex_digest.len(), 64);
}

#[test]
fn rust16_ack_batch_v3_strict_payload_and_response_validation() {
    use kp_crm_sync::audit::logger::AckResolution;
    use kp_crm_sync::cdc::ack_batch_v3::{
        build_ack_v3_payload, validate_v3_response, AckBatchV3Item,
    };
    use kp_crm_sync::cdc::contract::CdcV3Record;
    use kp_crm_sync::domain::key::CdcKey;

    let epoch = "11111111-1111-1111-1111-111111111111";
    let rev1 = "22222222-2222-2222-2222-222222222222";
    let rev2 = "33333333-3333-3333-3333-333333333333";

    let rec_num = CdcV3Record {
        tabla: "ccd_archivos".into(),
        key: CdcKey::uint(u64::MAX),
        revision: rev1.into(),
        fecha_utc: chrono::Utc::now(),
    };
    let rec_txt = CdcV3Record {
        tabla: "notifications".into(),
        key: CdcKey::text("Avisó-😀"),
        revision: rev1.into(),
        fecha_utc: chrono::Utc::now(),
    };

    assert!(build_ack_v3_payload(&[]).is_err());
    let payload = build_ack_v3_payload(&[rec_num.clone(), rec_txt.clone()]).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(parsed[0]["fila_id"], "18446744073709551615");
    assert_eq!(parsed[1]["tipo_clave"], "text");
    assert_eq!(parsed[1]["fila_id"], "Avisó-😀");

    // Alias lógico duplicado en el mismo lote debe rechazarse
    let rec_alias = CdcV3Record {
        tabla: "notifications".into(),
        key: CdcKey::text("AVISO-😀"),
        revision: rev2.into(),
        fecha_utc: chrono::Utc::now(),
    };
    assert!(build_ack_v3_payload(&[rec_txt.clone(), rec_alias]).is_err());

    let resp = vec![
        AckBatchV3Item {
            contract_version: 3,
            idx: 1,
            epoch: epoch.into(),
            tabla: "ccd_archivos".into(),
            tipo_clave: "uint".into(),
            fila_id: u64::MAX.to_string(),
            revision: rev1.into(),
            status: "confirmed".into(),
            current_revision: Some(rev1.into()),
            current_fila_id: Some(u64::MAX.to_string()),
        },
        AckBatchV3Item {
            contract_version: 3,
            idx: 2,
            epoch: epoch.into(),
            tabla: "notifications".into(),
            tipo_clave: "text".into(),
            fila_id: "Avisó-😀".into(),
            revision: rev1.into(),
            status: "superseded".into(),
            current_revision: Some(rev2.into()),
            current_fila_id: Some("AVISO-😀".into()),
        },
    ];

    let outcomes = validate_v3_response(epoch, &[rec_num.clone(), rec_txt.clone()], &resp).unwrap();
    assert_eq!(outcomes[0].resolution, AckResolution::Confirmed);
    assert_eq!(outcomes[1].resolution, AckResolution::Superseded);

    // Alteración case-only en el eco de fila_id debe rechazarse
    let mut bad_echo = resp.clone();
    bad_echo[1].fila_id = "AVISO-😀".into();
    assert!(validate_v3_response(epoch, &[rec_num, rec_txt], &bad_echo).is_err());
}

#[test]
fn rust16_extract_authorized_scope_preserves_all_columns_and_excludes_secrets() {
    use kp_crm_sync::domain::row::{DatabaseRow, RowValue};
    let mut prom = DatabaseRow::new();
    for col in CrmTable::PromesasPago.replicated_columns() {
        prom.insert((*col).into(), RowValue::Text(format!("val_{col}")));
    }
    let scope = prom.extract_authorized_scope(CrmTable::PromesasPago);
    let obj = scope.as_object().unwrap();
    assert_eq!(obj.len(), CrmTable::PromesasPago.replicated_columns().len());
    for col in CrmTable::PromesasPago.replicated_columns() {
        assert_eq!(obj[*col], format!("val_{col}"));
    }

    let mut usr = DatabaseRow::new();
    usr.insert("id".into(), RowValue::Unsigned(1));
    usr.insert("email".into(), RowValue::Text("asesor@example.test".into()));
    usr.insert("password".into(), RowValue::Text("hash".into()));
    usr.insert("remember_token".into(), RowValue::Text("tok".into()));
    usr.insert(
        "email_verified_at".into(),
        RowValue::Text("2026-01-01 00:00:00".into()),
    );
    usr.insert("data".into(), RowValue::Text("priv".into()));
    let uscope = usr.extract_scope();
    let uobj = uscope.as_object().unwrap();
    assert!(uobj.contains_key("email"));
    assert!(!uobj.contains_key("password"));
    assert!(!uobj.contains_key("remember_token"));
    assert!(!uobj.contains_key("email_verified_at"));
    assert!(!uobj.contains_key("data"));
    assert_eq!(
        DatabaseRow::mask_email("asesor@example.test"),
        "a***@example.test"
    );
}

#[test]
fn rust16_report_resolver_extracts_insert_update_delete_before_after_images() {
    use kp_crm_sync::reports::incremental::{
        AffectedClientGroup, CambioAuditRecord, IncrementalReportResolver,
    };
    use serde_json::json;

    let changes = vec![
        // clientes_cuentas UPDATE cambiando entidad y cosecha -> debe incluir ambas imágenes
        CambioAuditRecord {
            tabla: "clientes_cuentas".into(),
            fila_id: "10".into(),
            accion: "UPDATE".into(),
            alcance_anterior: Some(json!({
                "id": 10,
                "numdoc": "00012345",
                "operacion": "000777",
                "entidad": "BANCO_A",
                "cosecha": "2026-01"
            })),
            alcance_nuevo: Some(json!({
                "id": 10,
                "numdoc": "00012345",
                "operacion": "000777",
                "entidad": "BANCO_B",
                "cosecha": "2026-02"
            })),
        },
        // asignar_clientes UPDATE pasando de pendiente -> aprobada
        CambioAuditRecord {
            tabla: "asignar_clientes".into(),
            fila_id: "20".into(),
            accion: "UPDATE".into(),
            alcance_anterior: Some(json!({
                "id": 20,
                "cliente_cuenta_id": 99,
                "numdoc": "00099999",
                "operacion": "000888",
                "estado": "pendiente"
            })),
            alcance_nuevo: Some(json!({
                "id": 20,
                "cliente_cuenta_id": 100,
                "numdoc": "00099999",
                "operacion": "000888",
                "estado": "aprobada"
            })),
        },
        // users UPDATE sin cambio de name -> ignorado; DELETE -> incluido
        CambioAuditRecord {
            tabla: "users".into(),
            fila_id: "5".into(),
            accion: "UPDATE".into(),
            alcance_anterior: Some(json!({"id": 5, "name": "Ana", "active": 1})),
            alcance_nuevo: Some(json!({"id": 5, "name": "Ana", "active": 0})),
        },
        CambioAuditRecord {
            tabla: "users".into(),
            fila_id: "6".into(),
            accion: "DELETE".into(),
            alcance_anterior: Some(json!({"id": 6, "name": "Luis"})),
            alcance_nuevo: None,
        },
    ];

    let refs = IncrementalReportResolver::collect_scope_references_from_changes(&changes)
        .expect("Cambios válidos deben resolverse sin error");
    assert!(refs.direct_groups.contains(&AffectedClientGroup {
        numdoc: "00012345".into(),
        entidad: Some("BANCO_A".into()),
        cosecha: Some("2026-01".into()),
    }));
    assert!(refs.direct_groups.contains(&AffectedClientGroup {
        numdoc: "00012345".into(),
        entidad: Some("BANCO_B".into()),
        cosecha: Some("2026-02".into()),
    }));
    assert!(!refs.cuenta_ids.contains(&99));
    assert!(refs.cuenta_ids.contains(&100));
    assert!(refs
        .doc_op_pairs
        .contains(&("00099999".into(), "000888".into())));
    assert!(!refs.user_ids.contains(&5));
    assert!(refs.user_ids.contains(&6));
}

#[test]
fn rust16_pilot_v16_reports_config_guards() {
    use kp_crm_sync::config::{AppConfig, CdcProtocol};
    use kp_crm_sync::domain::table::CrmTable;

    let base_pilot_v16 = AppConfig {
        protocol: CdcProtocol::V3,
        environment: "pilot_v16".into(),
        allow_apply: true,
        log_format: "text".into(),
        periodo_activo: 202612,
        enabled_periods: vec![202611, 202612],
        execute_reports: false,
        source_url: "mysql://u:p@127.0.0.1:13306/u480021566_prueba".into(),
        source_max_connections: 2,
        source_min_connections: 1,
        source_timeout_secs: 30,
        target_url: "mysql://u:p@127.0.0.1:3306/kp_crm_replica_v16_test".into(),
        target_schema: "kp_crm_replica_v16_test".into(),
        target_max_connections: 3,
        target_min_connections: 1,
        target_timeout_secs: 30,
        control_db: "kp_control_v16_test".into(),
        reports_db: "kp_reportes_v16_test".into(),
        authorized_source_dbs: vec!["u480021566_prueba".into()],
        source_db_name: "u480021566_prueba".into(),
        batch_size: 500,
        max_budget_secs: 60,
        retry_attempts: 3,
        retry_backoff_ms: 500,
        enabled_tables: CrmTable::all_in_dependency_order()
            .iter()
            .map(|t| t.table_name().to_string())
            .collect(),
    };

    // Reportes automáticos/aplicación deshabilitados por defecto
    assert!(base_pilot_v16.validate_reports_command(false).is_ok());
    assert!(base_pilot_v16.validate_reports_command(true).is_err());

    // Permitido con --apply únicamente cuando todos los esquemas piloto coinciden y flags activos
    let mut allowed = base_pilot_v16.clone();
    allowed.execute_reports = true;
    assert!(allowed.validate_reports_command(true).is_ok());

    let mut no_apply_flag = allowed.clone();
    no_apply_flag.allow_apply = false;
    assert!(no_apply_flag.validate_reports_command(true).is_err());

    // Cualquier desvío en origen, réplica, control, reportes o protocolo debe rechazarse
    let mut bad_reports = allowed.clone();
    bad_reports.reports_db = "kp_reportes".into();
    assert!(bad_reports.validate_reports_command(true).is_err());
    assert!(bad_reports.validate_reports_command(false).is_err());

    let mut bad_source = allowed.clone();
    bad_source.source_db_name = "u480021566_kpinvest_bd".into();
    assert!(bad_source.validate_reports_command(true).is_err());

    let mut bad_target = allowed.clone();
    bad_target.target_schema = "kp_crm_replica".into();
    assert!(bad_target.validate_reports_command(true).is_err());

    let mut bad_control = allowed.clone();
    bad_control.control_db = "kp_control".into();
    assert!(bad_control.validate_reports_command(true).is_err());

    let mut bad_proto = allowed.clone();
    bad_proto.protocol = CdcProtocol::LegacyV2;
    assert!(bad_proto.validate_reports_command(true).is_err());

    let mut legacy_pilot = allowed.clone();
    legacy_pilot.environment = "pilot".into();
    assert!(legacy_pilot.validate_reports_command(true).is_err());
}

#[test]
fn rust16_report_resolver_rejects_invalid_audit_scope() {
    use kp_crm_sync::reports::{CambioAuditRecord, IncrementalReportResolver};
    use serde_json::json;

    let non_object = vec![CambioAuditRecord {
        tabla: "clientes_cuentas".into(),
        fila_id: "1".into(),
        accion: "UPDATE".into(),
        alcance_anterior: Some(json!("corrupt-scope")),
        alcance_nuevo: None,
    }];
    assert!(
        IncrementalReportResolver::collect_scope_references_from_changes(&non_object).is_err(),
        "Debe fallar si alcance_anterior no es un objeto JSON"
    );

    let bad_cid = vec![CambioAuditRecord {
        tabla: "asignar_clientes".into(),
        fila_id: "2".into(),
        accion: "INSERT".into(),
        alcance_anterior: None,
        alcance_nuevo: Some(json!({
            "cliente_cuenta_id": "not-an-integer",
            "estado": "aprobada"
        })),
    }];
    assert!(
        IncrementalReportResolver::collect_scope_references_from_changes(&bad_cid).is_err(),
        "Debe fallar ante cliente_cuenta_id no numérico"
    );

    let bad_user_id = vec![CambioAuditRecord {
        tabla: "users".into(),
        fila_id: "abc-not-u64".into(),
        accion: "DELETE".into(),
        alcance_anterior: Some(json!({"id": 1, "name": "Ana"})),
        alcance_nuevo: None,
    }];
    assert!(
        IncrementalReportResolver::collect_scope_references_from_changes(&bad_user_id).is_err(),
        "Debe fallar ante fila_id inválido en users"
    );

    let missing_insert_scope = vec![CambioAuditRecord {
        tabla: "clientes_cuentas".into(),
        fila_id: "3".into(),
        accion: "INSERT".into(),
        alcance_anterior: None,
        alcance_nuevo: None,
    }];
    assert!(
        IncrementalReportResolver::collect_scope_references_from_changes(&missing_insert_scope)
            .is_err(),
        "INSERT sin alcance_nuevo debe detener el lote"
    );
}

#[test]
fn rust16_period_lima_dec_2026_to_jan_2027_and_dynamic_tables() {
    use chrono::{TimeZone, Utc};
    use kp_crm_sync::reports::PeriodManager;

    let before_midnight = Utc.with_ymd_and_hms(2027, 1, 1, 4, 59, 59).unwrap();
    let at_midnight = Utc.with_ymd_and_hms(2027, 1, 1, 5, 0, 0).unwrap();

    assert_eq!(PeriodManager::period_lima_for_utc(before_midnight), 202612);
    assert_eq!(PeriodManager::period_lima_for_utc(at_midnight), 202701);
    assert_eq!(
        PeriodManager::exclusions_table_name(202701),
        "asignaciones_excluidas_202701"
    );
    assert!(PeriodManager::is_historical(202612, 202701));
    assert!(!PeriodManager::is_historical(202701, 202701));
    assert!(PeriodManager::is_valid_yyyymm(202701));
    assert!(!PeriodManager::is_valid_yyyymm(202713));
}

#[test]
fn rust16_snapshot_graph_separates_scheduled_queried_and_confirmed_absences() {
    use kp_crm_sync::cdc::SnapshotGraphState;
    use kp_crm_sync::domain::key::CdcKey;
    use kp_crm_sync::domain::manifest::ManifestV3;
    use kp_crm_sync::domain::row::{DatabaseRow, RowValue};
    use kp_crm_sync::domain::table::CrmTable;
    use std::collections::HashMap;

    let manifest = ManifestV3::get();
    let mut graph = SnapshotGraphState::default();

    // 1. Fila activa asignar_clientes(50) referencia padres users(1) y clientes_cuentas(10)
    let mut assign_row = DatabaseRow::new();
    assign_row.insert("id".to_string(), RowValue::Unsigned(50));
    assign_row.insert("cliente_cuenta_id".to_string(), RowValue::Unsigned(10));
    assign_row.insert("solicitante_user_id".to_string(), RowValue::Unsigned(1));
    let mut initial_fetched = HashMap::new();
    initial_fetched.insert(CdcKey::uint(50), assign_row);
    graph.record_query_results(
        CrmTable::AsignarClientes,
        &[CdcKey::uint(50)],
        initial_fetched,
    );

    // 2. Programar padres salientes sin consultarlos aún
    let to_expand = graph.schedule_missing_outgoing_parents(manifest);
    assert!(to_expand.contains_key(&CrmTable::Users));
    assert!(to_expand.contains_key(&CrmTable::ClientesCuentas));
    assert!(graph
        .scheduled_keys
        .contains(&("users".to_string(), CdcKey::uint(1))));
    assert!(graph
        .scheduled_keys
        .contains(&("clientes_cuentas".to_string(), CdcKey::uint(10))));

    // Invariante crítica: un padre simplemente programado NO debe figurar como consultado ni ausente
    assert!(!graph
        .queried_keys
        .contains(&("users".to_string(), CdcKey::uint(1))));
    assert!(!graph
        .queried_keys
        .contains(&("clientes_cuentas".to_string(), CdcKey::uint(10))));
    assert!(graph.confirmed_absent_keys.is_empty());
    assert!(graph.take_unprobed_confirmed_absences().is_empty());

    // 3. Simular consulta exitosa de users(1) existente: no genera ausencia confirmada
    let mut user_row = DatabaseRow::new();
    user_row.insert("id".to_string(), RowValue::Unsigned(1));
    let mut users_fetched = HashMap::new();
    users_fetched.insert(CdcKey::uint(1), user_row);
    graph.record_query_results(CrmTable::Users, &[CdcKey::uint(1)], users_fetched);
    assert!(graph
        .queried_keys
        .contains(&("users".to_string(), CdcKey::uint(1))));
    assert!(graph
        .source_rows
        .contains_key(&("users".to_string(), CdcKey::uint(1))));
    assert!(graph.confirmed_absent_keys.is_empty());
    assert!(graph.take_unprobed_confirmed_absences().is_empty());

    // 4. Simular consulta completada donde clientes_cuentas(10) sí está ausente
    graph.record_query_results(
        CrmTable::ClientesCuentas,
        &[CdcKey::uint(10)],
        HashMap::new(),
    );
    assert!(graph
        .queried_keys
        .contains(&("clientes_cuentas".to_string(), CdcKey::uint(10))));
    assert!(graph
        .confirmed_absent_keys
        .contains(&("clientes_cuentas".to_string(), CdcKey::uint(10))));

    // Debe inspeccionarse exactamente una vez
    let unprobed = graph.take_unprobed_confirmed_absences();
    assert_eq!(
        unprobed,
        vec![(CrmTable::ClientesCuentas, CdcKey::uint(10))]
    );
    assert!(graph.take_unprobed_confirmed_absences().is_empty());
}

#[test]
fn rust16_transient_snapshot_error_classification() {
    use kp_crm_sync::cdc::consumer::is_transient_snapshot_error;
    use kp_crm_sync::error::{CdcError, ConfigError, DatabaseError, SyncAppError};

    let tls_drop = SyncAppError::Database(DatabaseError::QueryFailed {
        target: "ccd_cliente_cuenta batch".into(),
        source: sqlx::Error::Protocol(
            "peer closed connection without sending TLS close_notify".into(),
        ),
    });
    assert!(is_transient_snapshot_error(&tls_drop));

    let io_reset = SyncAppError::Database(DatabaseError::QueryFailed {
        target: "clientes_cuentas batch".into(),
        source: sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection reset by peer",
        )),
    });
    assert!(is_transient_snapshot_error(&io_reset));

    let pool_timeout = SyncAppError::Database(DatabaseError::TransactionError {
        target: "snapshot_source".into(),
        source: sqlx::Error::PoolTimedOut,
    });
    assert!(is_transient_snapshot_error(&pool_timeout));

    let non_convergent = SyncAppError::Cdc(CdcError::ReadFailed(
        "El grafo de dependencias no convergió tras 256 saltos".into(),
    ));
    assert!(!is_transient_snapshot_error(&non_convergent));

    let manifest_err = SyncAppError::Cdc(CdcError::ReadFailed(
        "manifest_sha256 inválido en origen".into(),
    ));
    assert!(!is_transient_snapshot_error(&manifest_err));

    let auth_err = SyncAppError::Config(ConfigError::UnauthorizedSourceDatabase {
        db_name: "otra_bd".into(),
        authorized: vec!["kp_crm_cdc16_testing".into()],
    });
    assert!(!is_transient_snapshot_error(&auth_err));
}

#[test]
fn asignaciones_v2_rust_prod_05_metas_payments_mc_and_powerquery_headers() {
    use kp_crm_sync::reports::{
        build_payment_columns_layout, build_powerquery_commercial_headers, distribute_group_meta,
        format_estado_pago, is_excluded_operational_gestor, is_zero_meta_gestor,
        mejor_gestion_header, resolve_situacion_and_mc, validate_meta_rules, AlcanceMeta,
        CategoriaMc, MetaRuleSpec, TCanal,
    };
    use rust_decimal::Decimal;
    use std::collections::HashMap;
    use std::str::FromStr;

    // 1. Meta KP INVEST = 36000.00 exacta a céntimos (determinista, no por cosecha)
    let meta_kp = Decimal::from_str("36000.00").unwrap();
    let clients = vec![
        (10u64, Decimal::from_str("500000.00").unwrap()),
        (20u64, Decimal::from_str("1000000.00").unwrap()),
        (30u64, Decimal::from_str("500000.00").unwrap()),
    ];
    let dist = distribute_group_meta(meta_kp, &clients).unwrap();
    assert_eq!(dist[0].1, Decimal::from_str("9000.00").unwrap());
    assert_eq!(dist[1].1, Decimal::from_str("18000.00").unwrap());
    assert_eq!(dist[2].1, Decimal::from_str("9000.00").unwrap());
    assert_eq!(dist.iter().map(|(_, m)| *m).sum::<Decimal>(), meta_kp);

    // Ajuste determinista por restos mayores (3334.00 / 3)
    let odd_meta = Decimal::from_str("3334.00").unwrap();
    let equal_caps = vec![
        (1u64, Decimal::from_str("100.00").unwrap()),
        (2u64, Decimal::from_str("100.00").unwrap()),
        (3u64, Decimal::from_str("100.00").unwrap()),
    ];
    let odd_dist1 = distribute_group_meta(odd_meta, &equal_caps).unwrap();
    let odd_dist2 = distribute_group_meta(odd_meta, &equal_caps).unwrap();
    assert_eq!(odd_dist1, odd_dist2);
    assert_eq!(odd_dist1.iter().map(|(_, m)| *m).sum::<Decimal>(), odd_meta);
    assert_eq!(odd_dist1[0].1, Decimal::from_str("1111.34").unwrap());
    assert_eq!(odd_dist1[1].1, Decimal::from_str("1111.33").unwrap());
    assert_eq!(odd_dist1[2].1, Decimal::from_str("1111.33").unwrap());

    // Capital cero o negativo rechazados
    assert!(distribute_group_meta(meta_kp, &[(1, Decimal::ZERO)]).is_err());
    assert!(distribute_group_meta(meta_kp, &[(1, Decimal::from_str("-10.00").unwrap())]).is_err());

    // 2. Validar las 31 reglas oficiales de 202612 y rechazo de duplicados con COSECHA=NULL
    let out_29: [(&str, &str); 29] = [
        ("BBVA1", "0.00"),
        ("BBVA2", "0.00"),
        ("BBVA3", "0.00"),
        ("BBVA4", "0.00"),
        ("BBVA5", "0.00"),
        ("BBVA6", "0.00"),
        ("BBVA7", "0.00"),
        ("BBVA8", "0.00"),
        ("CAJAAQP1", "2000.00"),
        ("CAJAAQP2", "2667.00"),
        ("CAJAAQP3", "2667.00"),
        ("CAJAAQP4", "5334.00"),
        ("CAJAAQP5", "4667.00"),
        ("CONFIANZA", "3334.00"),
        ("CONFIANZA_2", "3334.00"),
        ("CONFIANZA_3", "6000.00"),
        ("CONFIANZA_4", "6001.00"),
        ("CONFIANZA_5", "6000.00"),
        ("CONFIANZA_6", "7334.00"),
        ("CONFIANZA_7", "7334.00"),
        ("CONFIANZA_8", "7334.00"),
        ("CONFIANZA_9", "7334.00"),
        ("CONFIANZA_10", "11334.00"),
        ("CONFIANZA_11", "11334.00"),
        ("CONFIANZA_12", "11334.00"),
        ("COMPARTAMOS_1", "11334.00"),
        ("COMPARTAMOS_2", "13334.00"),
        ("COMPARTAMOS_3", "13334.00"),
        ("WANDOO_1", "3334.00"),
    ];
    let mut rules_31 = vec![
        MetaRuleSpec {
            periodo: 202612,
            t_canal: TCanal::KpInvest,
            cosecha: None,
            alcance: AlcanceMeta::PorAsesor,
            meta: Decimal::from_str("36000.00").unwrap(),
        },
        MetaRuleSpec {
            periodo: 202612,
            t_canal: TCanal::Judicial,
            cosecha: None,
            alcance: AlcanceMeta::TodoCanal,
            meta: Decimal::from_str("0.00").unwrap(),
        },
    ];
    let mut sum_out = Decimal::ZERO;
    for (cos, amt) in out_29 {
        let d = Decimal::from_str(amt).unwrap();
        sum_out += d;
        rules_31.push(MetaRuleSpec {
            periodo: 202612,
            t_canal: TCanal::Out,
            cosecha: Some(cos.to_string()),
            alcance: AlcanceMeta::PorEmpresaCosecha,
            meta: d,
        });
    }
    assert_eq!(rules_31.len(), 31);
    assert_eq!(sum_out, Decimal::from_str("146678.00").unwrap());
    assert_eq!(
        sum_out * Decimal::from(3),
        Decimal::from_str("440034.00").unwrap()
    );
    validate_meta_rules(&rules_31).unwrap();

    // Duplicado con COSECHA = NULL debe fallar
    let mut dup_rules = rules_31.clone();
    dup_rules.push(MetaRuleSpec {
        periodo: 202612,
        t_canal: TCanal::KpInvest,
        cosecha: None,
        alcance: AlcanceMeta::PorAsesor,
        meta: Decimal::from_str("36000.00").unwrap(),
    });
    assert!(validate_meta_rules(&dup_rules).is_err());

    // 3. Gestores meta cero y exclusiones operativas
    for g in [
        "BOLSA",
        "BOLSA 01",
        "BOLSA 02",
        "BOLSA 03",
        "MONTOS=<250",
        "MONTOS MENORES",
        "MONTOS PEQUEÑOS",
        "MONTOS PEQUENOS",
        "FALLECIDO",
        "FALLECIDOS",
        "ARMANDO CAMONES",
        "GISELLA GAONA",
    ] {
        assert!(is_zero_meta_gestor(g), "Debe ser meta cero: {g}");
    }
    assert!(!is_zero_meta_gestor("ESCALL"));
    assert!(!is_zero_meta_gestor("BKC"));
    assert!(!is_zero_meta_gestor("JyC"));
    assert!(is_excluded_operational_gestor("FinanCobro"));
    assert!(is_excluded_operational_gestor("Cancelados"));

    // 4. Columnas dinámicas de pagos y encabezados Power Query (202612 = 51 cols, 202701, 202707)
    let (h_dec, p_dec) = build_powerquery_commercial_headers(202612).unwrap();
    assert_eq!(h_dec.len(), 51);
    assert!(!h_dec.contains(&"ID".to_string()));
    assert!(!h_dec.contains(&"PERIODO".to_string()));
    assert_eq!(h_dec[0], "CADENA");
    assert_eq!(h_dec[1], "FECHA_COMPRA");
    assert_eq!(h_dec[20], "MEJOR GESTION NOVIEMBRE");
    assert_eq!(h_dec[34], "DEUDA_TOTAL");
    assert_eq!(h_dec[49], "ACUM_PAGO");
    assert_eq!(h_dec[50], "ESTADO_PAGO");
    let dec_pay_headers: Vec<&str> = p_dec.iter().map(|c| c.header.as_str()).collect();
    assert_eq!(
        dec_pay_headers,
        vec![
            "ACUM_2019",
            "ACUM_2020",
            "ACUM_2021",
            "ACUM_2022",
            "ACUM_2023",
            "ACUM_2024",
            "ACUM_2025",
            "ACUM_ENE_MAY26",
            "PAG_JUN26",
            "PAG_JUL26",
            "PAG_AGO26",
            "PAG_SET26",
            "PAG_OCT26",
            "PAG_NOV26"
        ]
    );

    let jan_pay_headers: Vec<String> = build_payment_columns_layout(202701)
        .unwrap()
        .into_iter()
        .map(|c| c.header)
        .collect();
    assert_eq!(
        jan_pay_headers,
        vec![
            "ACUM_2019",
            "ACUM_2020",
            "ACUM_2021",
            "ACUM_2022",
            "ACUM_2023",
            "ACUM_2024",
            "ACUM_2025",
            "ACUM_ENE_JUN26",
            "PAG_JUL26",
            "PAG_AGO26",
            "PAG_SET26",
            "PAG_OCT26",
            "PAG_NOV26",
            "PAG_DIC26"
        ]
    );
    assert_eq!(
        mejor_gestion_header(202701).unwrap(),
        "MEJOR GESTION DICIEMBRE"
    );
    assert_eq!(mejor_gestion_header(202702).unwrap(), "MEJOR GESTION ENERO");

    let jul_pay_headers: Vec<String> = build_payment_columns_layout(202707)
        .unwrap()
        .into_iter()
        .map(|c| c.header)
        .collect();
    assert_eq!(
        jul_pay_headers,
        vec![
            "ACUM_2019",
            "ACUM_2020",
            "ACUM_2021",
            "ACUM_2022",
            "ACUM_2023",
            "ACUM_2024",
            "ACUM_2025",
            "ACUM_2026",
            "PAG_ENE27",
            "PAG_FEB27",
            "PAG_MAR27",
            "PAG_ABR27",
            "PAG_MAY27",
            "PAG_JUN27"
        ]
    );

    // 4b. Escenarios futuros obligatorios: Agosto 2027, Enero 2028 y Agosto 2028
    //     Verifica que el número de columnas aumenta dinámicamente sin mezclar años
    let aug27_cols = build_payment_columns_layout(202708).unwrap();
    let aug27_h: Vec<&str> = aug27_cols.iter().map(|c| c.header.as_str()).collect();
    assert_eq!(
        aug27_h,
        vec![
            "ACUM_2019",
            "ACUM_2020",
            "ACUM_2021",
            "ACUM_2022",
            "ACUM_2023",
            "ACUM_2024",
            "ACUM_2025",
            "ACUM_2026",
            "ACUM_ENE27",
            "PAG_FEB27",
            "PAG_MAR27",
            "PAG_ABR27",
            "PAG_MAY27",
            "PAG_JUN27",
            "PAG_JUL27"
        ]
    );
    assert_eq!(
        build_powerquery_commercial_headers(202708).unwrap().0.len(),
        52
    );

    let jan28_cols = build_payment_columns_layout(202801).unwrap();
    let jan28_h: Vec<&str> = jan28_cols.iter().map(|c| c.header.as_str()).collect();
    assert_eq!(
        jan28_h,
        vec![
            "ACUM_2019",
            "ACUM_2020",
            "ACUM_2021",
            "ACUM_2022",
            "ACUM_2023",
            "ACUM_2024",
            "ACUM_2025",
            "ACUM_2026",
            "ACUM_ENE_JUN27",
            "PAG_JUL27",
            "PAG_AGO27",
            "PAG_SET27",
            "PAG_OCT27",
            "PAG_NOV27",
            "PAG_DIC27"
        ]
    );
    assert_eq!(
        build_powerquery_commercial_headers(202801).unwrap().0.len(),
        52
    );

    let aug28_cols = build_payment_columns_layout(202808).unwrap();
    let aug28_h: Vec<&str> = aug28_cols.iter().map(|c| c.header.as_str()).collect();
    assert_eq!(
        aug28_h,
        vec![
            "ACUM_2019",
            "ACUM_2020",
            "ACUM_2021",
            "ACUM_2022",
            "ACUM_2023",
            "ACUM_2024",
            "ACUM_2025",
            "ACUM_2026",
            "ACUM_2027",
            "ACUM_ENE28",
            "PAG_FEB28",
            "PAG_MAR28",
            "PAG_ABR28",
            "PAG_MAY28",
            "PAG_JUN28",
            "PAG_JUL28"
        ]
    );
    assert_eq!(
        build_powerquery_commercial_headers(202808).unwrap().0.len(),
        53
    );

    // Verificar partición mutuamente excluyente (SUM columnas == ACUM_PAGO) en los 6 periodos clave
    let sample_payments = vec![
        (201905u32, Decimal::from_str("100.00").unwrap()),
        (202512u32, Decimal::from_str("200.00").unwrap()),
        (202604u32, Decimal::from_str("300.00").unwrap()),
        (202611u32, Decimal::from_str("400.00").unwrap()),
        (202612u32, Decimal::from_str("500.00").unwrap()),
        (202701u32, Decimal::from_str("600.00").unwrap()),
        (202705u32, Decimal::from_str("700.00").unwrap()),
        (202711u32, Decimal::from_str("800.00").unwrap()),
        (202801u32, Decimal::from_str("900.00").unwrap()),
        (202806u32, Decimal::from_str("1000.00").unwrap()),
    ];
    for per in [202612u32, 202701, 202707, 202708, 202801, 202808] {
        let layout = build_payment_columns_layout(per).unwrap();
        let expected_total: Decimal = sample_payments
            .iter()
            .filter(|(p, _)| *p < per)
            .map(|(_, m)| *m)
            .sum();
        let bucket_sum: Decimal = layout
            .iter()
            .map(|col| {
                sample_payments
                    .iter()
                    .filter(|(p, _)| *p < per && col.matches_period(*p))
                    .map(|(_, m)| *m)
                    .sum::<Decimal>()
            })
            .sum();
        assert_eq!(
            bucket_sum, expected_total,
            "SUM(columnas visibles) debe coincidir exactamente con ACUM_PAGO en periodo {per}"
        );
    }

    // 5. ESTADO_PAGO comercial (SINPAGOS, años históricos, abreviaturas mensuales reales)
    assert_eq!(format_estado_pago(202612, None).unwrap(), "SINPAGOS");
    assert_eq!(format_estado_pago(202612, Some(201905)).unwrap(), "2019");
    assert_eq!(format_estado_pago(202612, Some(202512)).unwrap(), "2025");
    assert_eq!(format_estado_pago(202612, Some(202603)).unwrap(), "MAR26");
    assert_eq!(format_estado_pago(202612, Some(202609)).unwrap(), "SET26");
    assert_eq!(format_estado_pago(202612, Some(202611)).unwrap(), "NOV26");

    // 6. Matriz comercial MC y normalización de SITUACION
    let empty_cat = HashMap::new();
    assert_eq!(
        resolve_situacion_and_mc(None, &empty_cat),
        ("SIN GESTION".to_string(), Some(CategoriaMc::Sg), false)
    );
    assert_eq!(
        resolve_situacion_and_mc(Some("   "), &empty_cat),
        ("SIN GESTION".to_string(), Some(CategoriaMc::Sg), false)
    );
    assert_eq!(
        resolve_situacion_and_mc(Some("VIENEN PAGANDO"), &empty_cat).1,
        Some(CategoriaMc::CdPlus)
    );
    assert_eq!(
        resolve_situacion_and_mc(Some("DEJARON DE PAGAR EN OCT26"), &empty_cat).1,
        Some(CategoriaMc::CdPlus)
    );
    assert_eq!(
        resolve_situacion_and_mc(Some("INCUMPLIDO NOV26"), &empty_cat).1,
        Some(CategoriaMc::CdPlus)
    );
    assert_eq!(
        resolve_situacion_and_mc(Some("CLIENTE_CORTA_LA_LLAMADA"), &empty_cat).1,
        Some(CategoriaMc::CdMinus)
    );
    assert_eq!(
        resolve_situacion_and_mc(Some("CORTAN_LLAMADA"), &empty_cat).1,
        Some(CategoriaMc::Nc)
    );
    assert_eq!(
        resolve_situacion_and_mc(Some("MENSAJE_CON_FAMILIAR"), &empty_cat).1,
        Some(CategoriaMc::Ci)
    );
    let (_, unk_mc, is_unk) = resolve_situacion_and_mc(Some("TIPIFICACION_NUEVA_XYZ"), &empty_cat);
    assert!(unk_mc.is_none());
    assert!(is_unk);

    // 7. Clasificación real CANAL / T_CANAL (JUDICIAL nunca es KP INVEST; OUT es EXTERNO/OUT)
    use kp_crm_sync::reports::{classify_canal_and_t_canal, classify_effective_situacion};
    assert_eq!(
        classify_canal_and_t_canal("Alfredo Takach"),
        ("INTERNO", TCanal::Judicial)
    );
    assert_eq!(
        classify_canal_and_t_canal("Susana Alvarado"),
        ("INTERNO", TCanal::Judicial)
    );
    assert_eq!(
        classify_canal_and_t_canal("ESCALL"),
        ("EXTERNO", TCanal::Out)
    );
    assert_eq!(classify_canal_and_t_canal("BKC"), ("EXTERNO", TCanal::Out));
    assert_eq!(classify_canal_and_t_canal("JyC"), ("EXTERNO", TCanal::Out));
    assert_eq!(
        classify_canal_and_t_canal("Akemy Flores"),
        ("INTERNO", TCanal::KpInvest)
    );

    // 8. Clasificación efectiva de SITUACION por prioridad: pagos -> promesas incumplidas -> MEJOR_REACCION -> fallback
    assert_eq!(
        classify_effective_situacion(
            202612,
            Some(202611),
            Some(202610),
            Some("NO_CONTESTA"),
            None,
            &empty_cat
        )
        .unwrap(),
        (
            "VIENEN PAGANDO".to_string(),
            Some(CategoriaMc::CdPlus),
            false
        )
    );
    assert_eq!(
        classify_effective_situacion(
            202612,
            Some(202610),
            None,
            Some("NO_CONTESTA"),
            None,
            &empty_cat
        )
        .unwrap(),
        (
            "DEJARON DE PAGAR EN OCT26".to_string(),
            Some(CategoriaMc::CdPlus),
            false
        )
    );
    assert_eq!(
        classify_effective_situacion(202612, Some(202508), None, None, None, &empty_cat).unwrap(),
        (
            "DEJARON DE PAGAR EN 2025".to_string(),
            Some(CategoriaMc::CdPlus),
            false
        )
    );
    assert_eq!(
        classify_effective_situacion(
            202612,
            None,
            Some(202611),
            Some("NO_CONTESTA"),
            None,
            &empty_cat
        )
        .unwrap(),
        (
            "INCUMPLIDO NOV26".to_string(),
            Some(CategoriaMc::CdPlus),
            false
        )
    );
    // Promesa futura (>= 202612) NO debe clasificarse como incumplida
    assert_eq!(
        classify_effective_situacion(
            202612,
            None,
            Some(202612),
            Some("NO_CONTESTA"),
            None,
            &empty_cat
        )
        .unwrap(),
        ("NO_CONTESTA".to_string(), Some(CategoriaMc::Nc), false)
    );
    // Sin pagos, sin promesas incumplidas, sin MEJOR_REACCION -> SIN GESTION / SG
    assert_eq!(
        classify_effective_situacion(202612, None, None, Some("SIN GESTION"), None, &empty_cat)
            .unwrap(),
        ("SIN GESTION".to_string(), Some(CategoriaMc::Sg), false)
    );

    // 9. Jerarquía de gestiones y parser de columnas físicas históricas
    use kp_crm_sync::reports::{parse_physical_payment_column, tipificacion_priority_rank};
    assert!(
        tipificacion_priority_rank("PROPUESTA_DE_PAGO") < tipificacion_priority_rank("NEGOCIACION")
    );
    assert!(tipificacion_priority_rank("NEGOCIACION") < tipificacion_priority_rank("NO_CONTESTA"));
    assert!(tipificacion_priority_rank("NO_CONTESTA") < tipificacion_priority_rank("SIN GESTION"));
    assert_eq!(parse_physical_payment_column("ACUM_2024"), Some(202412));
    assert_eq!(parse_physical_payment_column("PAG_FEB26"), Some(202602));
    assert_eq!(parse_physical_payment_column("PAG_SET26"), Some(202609));
    assert_eq!(parse_physical_payment_column("PAG_OCT26"), Some(202610));
    assert_eq!(parse_physical_payment_column("ACUM_PAGO"), None);
}

#[test]
fn test_rust_prod_06_deferred_backoff_and_fair_retry_budget() {
    use kp_crm_sync::reports::{
        deferred_backoff_secs, deferred_retry_budget, DEFERRED_BACKOFF_SECS_ATTEMPT_1,
        DEFERRED_BACKOFF_SECS_ATTEMPT_2, DEFERRED_BACKOFF_SECS_ATTEMPT_3,
        DEFERRED_BACKOFF_SECS_ATTEMPT_4, DEFERRED_BACKOFF_SECS_MAX, DEFERRED_RETRY_MAX_BATCH,
    };

    // 1. Backoff progresivo y acotado (nunca agota ni descarta tareas deferred)
    assert_eq!(deferred_backoff_secs(0), 0);
    assert_eq!(deferred_backoff_secs(1), DEFERRED_BACKOFF_SECS_ATTEMPT_1);
    assert_eq!(deferred_backoff_secs(2), DEFERRED_BACKOFF_SECS_ATTEMPT_2);
    assert_eq!(deferred_backoff_secs(3), DEFERRED_BACKOFF_SECS_ATTEMPT_3);
    assert_eq!(deferred_backoff_secs(4), DEFERRED_BACKOFF_SECS_ATTEMPT_4);
    assert_eq!(deferred_backoff_secs(5), DEFERRED_BACKOFF_SECS_MAX);
    assert_eq!(deferred_backoff_secs(100), DEFERRED_BACKOFF_SECS_MAX);
    assert!(deferred_backoff_secs(1) < deferred_backoff_secs(2));
    assert!(deferred_backoff_secs(2) < deferred_backoff_secs(3));
    assert!(deferred_backoff_secs(3) < deferred_backoff_secs(4));
    assert!(deferred_backoff_secs(4) < deferred_backoff_secs(5));

    // 2. Presupuesto equitativo: pending/failed siempre tienen prioridad absoluta
    assert_eq!(deferred_retry_budget(5000, 5000), 0);
    assert_eq!(deferred_retry_budget(5000, 6000), 0);
    assert_eq!(deferred_retry_budget(5000, 4900), 100);
    assert_eq!(deferred_retry_budget(5000, 4000), DEFERRED_RETRY_MAX_BATCH);
    assert_eq!(deferred_retry_budget(5000, 0), DEFERRED_RETRY_MAX_BATCH);
    assert_eq!(deferred_retry_budget(100, 0), 100);
}

#[test]
fn test_canal_and_t_canal_catalog_resolution_and_external_gestores() {
    use kp_crm_sync::reports::{classify_canal_and_t_canal, resolve_canal_and_t_canal, TCanal};
    use std::collections::HashMap;

    // Fallback determinístico: KP INVEST / BOLSA -> INTERNO / KP INVEST; externos -> EXTERNO / OUT
    assert_eq!(
        classify_canal_and_t_canal("BOLSA"),
        ("INTERNO", TCanal::KpInvest)
    );
    assert_eq!(
        classify_canal_and_t_canal("Akemy Flores"),
        ("INTERNO", TCanal::KpInvest)
    );
    for ext in ["ESCALL", "BKC", "JyC", "Financobro", "Gisella Gaona"] {
        assert_eq!(
            classify_canal_and_t_canal(ext),
            ("EXTERNO", TCanal::Out),
            "Gestor externo {ext} debe clasificarse como EXTERNO / OUT"
        );
    }
    assert_eq!(
        classify_canal_and_t_canal("Alfredo Takach"),
        ("INTERNO", TCanal::Judicial)
    );
    assert_eq!(
        classify_canal_and_t_canal("Susana Alvarado"),
        ("INTERNO", TCanal::Judicial)
    );

    // Catálogo mantenible tiene precedencia sobre fallback sin hardcodear nombres nuevos
    let mut catalog: HashMap<String, (&'static str, TCanal)> = HashMap::new();
    catalog.insert(
        "AGENCIA EXTERNA NUEVA".to_string(),
        ("EXTERNO", TCanal::Out),
    );
    catalog.insert("NUEVO ASESOR KP".to_string(), ("INTERNO", TCanal::KpInvest));
    assert_eq!(
        resolve_canal_and_t_canal("  Agencia Externa Nueva ", &catalog),
        ("EXTERNO", TCanal::Out)
    );
    assert_eq!(
        resolve_canal_and_t_canal("Nuevo Asesor KP", &catalog),
        ("INTERNO", TCanal::KpInvest)
    );
    assert_eq!(
        resolve_canal_and_t_canal("Gisella Gaona", &catalog),
        ("EXTERNO", TCanal::Out)
    );
}

#[test]
fn test_peru_25_departamentos_zonas_aliases_and_priority() {
    use kp_crm_sync::reports::{
        canonical_peru_departamento_and_zona, resolve_departamento_and_zona_with_priority,
    };

    // 1. Verificar los 25 departamentos oficiales y sus zonas exactas
    let expected: [(&str, &str); 25] = [
        ("ANCASH", "NORTE"),
        ("CAJAMARCA", "NORTE"),
        ("LA LIBERTAD", "NORTE"),
        ("LAMBAYEQUE", "NORTE"),
        ("PIURA", "NORTE"),
        ("TUMBES", "NORTE"),
        ("AYACUCHO", "CENTRO"),
        ("CALLAO", "CENTRO"),
        ("HUANCAVELICA", "CENTRO"),
        ("HUANUCO", "CENTRO"),
        ("JUNIN", "CENTRO"),
        ("LIMA", "CENTRO"),
        ("PASCO", "CENTRO"),
        ("APURIMAC", "SUR"),
        ("AREQUIPA", "SUR"),
        ("CUSCO", "SUR"),
        ("ICA", "SUR"),
        ("MOQUEGUA", "SUR"),
        ("PUNO", "SUR"),
        ("TACNA", "SUR"),
        ("AMAZONAS", "ESTE"),
        ("LORETO", "ESTE"),
        ("MADRE DE DIOS", "ESTE"),
        ("SAN MARTIN", "ESTE"),
        ("UCAYALI", "ESTE"),
    ];
    for (dpto, zona) in expected {
        assert_eq!(
            canonical_peru_departamento_and_zona(dpto),
            Some((dpto, zona)),
            "Departamento oficial {dpto} debe mapear a zona {zona}"
        );
    }

    // 2. Alias, tildes y typos verificados en 202612
    assert_eq!(
        canonical_peru_departamento_and_zona("Áncash"),
        Some(("ANCASH", "NORTE"))
    );
    assert_eq!(
        canonical_peru_departamento_and_zona("AANCASH"),
        Some(("ANCASH", "NORTE"))
    );
    assert_eq!(
        canonical_peru_departamento_and_zona("San Martín"),
        Some(("SAN MARTIN", "ESTE"))
    );
    assert_eq!(
        canonical_peru_departamento_and_zona("CUZCO"),
        Some(("CUSCO", "SUR"))
    );
    assert_eq!(
        canonical_peru_departamento_and_zona("Provincia Constitucional del Callao"),
        Some(("CALLAO", "CENTRO"))
    );
    assert_eq!(
        canonical_peru_departamento_and_zona("LIMA-CALLAO"),
        Some(("LIMA", "CENTRO"))
    );

    // 3. Basura y extranjeros -> None
    for garbage in [
        "",
        "NULL",
        "null",
        "LAMENTABLEMENTE",
        "NO TENGO",
        "AV. AREQUIPA 1234",
        "123456",
        "MIAMI",
    ] {
        assert_eq!(
            canonical_peru_departamento_and_zona(garbage),
            None,
            "Valor '{garbage}' no debe mapear a ningún departamento oficial"
        );
    }

    // 4. Prioridad 1 (search_direcciones con regla Callao) > Prioridad 2 (CRM dpto) > Prioridad 3 (actual)
    assert_eq!(
        resolve_departamento_and_zona_with_priority(
            Some("SAN MARTIN"),
            None,
            Some("San Martin"),
            None
        ),
        Some(("SAN MARTIN", "ESTE"))
    );
    assert_eq!(
        resolve_departamento_and_zona_with_priority(None, Some("CALLAO"), Some("LIMA"), None),
        Some(("CALLAO", "CENTRO"))
    );
    assert_eq!(
        resolve_departamento_and_zona_with_priority(
            Some("NO TENGO"),
            None,
            Some("Arequipa"),
            Some("LIMA")
        ),
        Some(("AREQUIPA", "SUR"))
    );
    assert_eq!(
        resolve_departamento_and_zona_with_priority(None, None, Some("NULL"), Some("AANCASH")),
        Some(("ANCASH", "NORTE"))
    );
    assert_eq!(
        resolve_departamento_and_zona_with_priority(
            Some("MIAMI"),
            None,
            Some("NO TENGO"),
            Some("LAMENTABLEMENTE")
        ),
        None
    );
}
