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
    assert_eq!(manifest.ordered_tables.len(), 16);
    assert_eq!(manifest.raw.relationships.len(), 16);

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
        total_cols, 195,
        "Deben autorizarse exactamente 195 columnas (incluyendo users.email)"
    );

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
fn asignaciones_v2_proportional_meta_exact_cent_rounding_and_rules() {
    use kp_crm_sync::reports::{
        distribute_group_meta, dynamic_payment_years, is_excluded_operational_gestor,
        is_zero_meta_gestor, previous_n_periods, validate_meta_objectives, CanalObjetivo,
        MetaObjectiveSpec,
    };
    use rust_decimal::Decimal;
    use std::str::FromStr;

    // 1. Distribución proporcional exacta a céntimos (38000.00 entre 3 capitales iguales)
    let meta_asesor = Decimal::from_str("38000.00").unwrap();
    let clients = vec![
        (10u64, Decimal::from_str("100.00").unwrap()),
        (20u64, Decimal::from_str("100.00").unwrap()),
        (30u64, Decimal::from_str("100.00").unwrap()),
    ];
    let dist1 = distribute_group_meta(meta_asesor, &clients).unwrap();
    let dist2 = distribute_group_meta(meta_asesor, &clients).unwrap();
    assert_eq!(dist1, dist2, "El ajuste de redondeo debe ser determinista");
    let total: Decimal = dist1.iter().map(|(_, m)| *m).sum();
    assert_eq!(total, meta_asesor);
    assert_eq!(dist1[0].1, Decimal::from_str("12666.67").unwrap());
    assert_eq!(dist1[1].1, Decimal::from_str("12666.67").unwrap());
    assert_eq!(dist1[2].1, Decimal::from_str("12666.66").unwrap());

    // 2. Grupo sin capital positivo debe fallar en distribución directa
    let zero_cap = vec![(1u64, Decimal::ZERO)];
    assert!(distribute_group_meta(meta_asesor, &zero_cap).is_err());

    // 3. Validación de objetivos: rechaza general + por cosecha duplicados para el mismo gestor
    let conflicting = vec![
        MetaObjectiveSpec {
            periodo: 202612,
            canal: CanalObjetivo::Asesor,
            gestor: "Asesor Uno".into(),
            cosecha: None,
            meta_objetivo: meta_asesor,
            confirmado: true,
        },
        MetaObjectiveSpec {
            periodo: 202612,
            canal: CanalObjetivo::Asesor,
            gestor: "Asesor Uno".into(),
            cosecha: Some("2025-Q1".into()),
            meta_objetivo: Decimal::from_str("10000.00").unwrap(),
            confirmado: true,
        },
    ];
    assert!(validate_meta_objectives(&conflicting).is_err());

    // 4. ESCALL con objetivo no confirmado genera advertencia sin alterar importe
    let escall = vec![MetaObjectiveSpec {
        periodo: 202612,
        canal: CanalObjetivo::Empresa,
        gestor: "ESCALL".into(),
        cosecha: Some("COS_01".into()),
        meta_objetivo: Decimal::from_str("146678.00").unwrap(),
        confirmado: false,
    }];
    let diags = validate_meta_objectives(&escall).unwrap();
    assert_eq!(diags.len(), 1);
    assert_eq!(diags[0].code, "META_UNCONFIRMED");

    // 5. Gestores con meta cero obligatoria y exclusiones operativas
    for g in [
        "BOLSA",
        "BOLSA GENERAL",
        "CARTERA BOLSA",
        "MONTOS=<250",
        "MONTOS MENORES",
        "MONTOS PEQUEÑOS",
        "MONTOS PEQUENOS",
        "FALLECIDO",
        "FALLECIDOS",
        "ARMANDO CAMONES",
        "GISELLA GAONA",
    ] {
        assert!(is_zero_meta_gestor(g), "Debe tener meta cero: {g}");
    }
    assert!(!is_zero_meta_gestor("MARIA PEREZ"));
    assert!(!is_zero_meta_gestor("ESCALL"));

    for ex in [
        "Cancelados",
        "Consorcio De Abogados Del Perú",
        "Recupera Asociados",
        "FinanCobro",
        "Sembrando 2026",
    ] {
        assert!(
            is_excluded_operational_gestor(ex),
            "Debe estar excluido de asignación operativa: {ex}"
        );
    }

    // 6. Ventana dinámica de 6 meses y años desde 2019 en cruce 202612 -> 202701
    assert_eq!(
        previous_n_periods(202701, 6).unwrap(),
        vec![202607, 202608, 202609, 202610, 202611, 202612]
    );
    assert_eq!(
        dynamic_payment_years(202701, 2019).unwrap(),
        vec![2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026, 2027]
    );
}
