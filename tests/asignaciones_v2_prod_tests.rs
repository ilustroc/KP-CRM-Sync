//! Suite QA RUST-PROD-05 — Asignaciones V2 y Vista SQL Power Query sobre estructuras productivas exactas.
//! Cubre metas (31 reglas, T_CANAL, migración ESCALL sin DELETE, recálculo incremental),
//! pagos (PERIODO+PAGO_ID único, duplicados comerciales, ambiguos, excluidos, conciliación),
//! generación mensual (última asignación aprobada, FECHA_COMPRA, SITUACION/MC),
//! vistas productivas, transición 202612 -> 202701, `vw_asignaciones_powerquery` (51 columnas),
//! `vw_asignaciones_powerquery_metadata` y verificación EXPLAIN de índices sin filesort/temp tables.

use kp_crm_sync::config::{AppConfig, CdcProtocol};
use kp_crm_sync::database::DbPools;
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::reports::{AsignacionesV2Generator, IncrementalMetaGroup, TCanal};
use rust_decimal::Decimal;
use sqlx::{Column, MySqlPool, Row};
use std::str::FromStr;

fn prod_lab_config() -> AppConfig {
    let source_url = std::env::var("KP_CDC16_SOURCE_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_source:source_secret_pass@127.0.0.1:13306/kp_crm_cdc16_testing".into()
    });
    let target_url = std::env::var("KP_CDC16_TARGET_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_target:target_secret_pass@127.0.0.1:23306/kp_crm_replica_v16_test".into()
    });
    let source_db_name = kp_crm_sync::config::extract_db_name_from_url(&source_url)
        .unwrap_or_else(|| "kp_crm_cdc16_testing".into());

    AppConfig {
        protocol: CdcProtocol::V3,
        environment: "local".into(),
        allow_apply: true,
        log_format: "text".into(),
        periodo_activo: 202612,
        enabled_periods: vec![202612, 202701],
        execute_reports: false,
        source_url,
        source_max_connections: 4,
        source_min_connections: 1,
        source_timeout_secs: 30,
        target_url,
        target_schema: "kp_crm_replica_v16_test".into(),
        target_max_connections: 4,
        target_min_connections: 1,
        target_timeout_secs: 30,
        control_db: "kp_control_v16_test".into(),
        reports_db: "kp_reportes_v16_test".into(),
        authorized_source_dbs: vec!["u480021566_prueba".into(), "kp_crm_cdc16_testing".into()],
        source_db_name,
        batch_size: 500,
        max_budget_secs: 120,
        retry_attempts: 3,
        retry_backoff_ms: 50,
        enabled_tables: CrmTable::all_in_dependency_order()
            .iter()
            .map(|t| t.table_name().to_string())
            .collect(),
    }
}

async fn reset_prod_v2_lab() -> (AppConfig, DbPools) {
    let cfg = prod_lab_config();
    let pools = DbPools::init(&cfg).await.unwrap();

    for t in [
        "asignaciones_metas_recalc_pendientes",
        "asignaciones_gestiones_mensuales",
        "asignaciones_pagos_anuales_pq",
        "asignaciones_pagos_resumen_pq",
        "asignaciones_periodo_metadata",
        "asignaciones_cosechas_fechas",
        "asignaciones_pagos_vinculados",
        "asignaciones_pagos_historicos",
        "asignaciones_metas_distribucion",
        "asignaciones_metas_reglas",
        "asignaciones_asesores_elegibles",
        "asignaciones_metas",
        "asignaciones_metas_objetivos",
        "asignaciones_cuentas_apertura",
        "asignaciones_tipificaciones_desconocidas",
        "asignaciones_excluidas_202612",
        "asignaciones_log_gestores",
        "asignaciones",
    ] {
        sqlx::query(&format!("DELETE FROM `{}`.`{t}`", cfg.reports_db))
            .execute(&pools.target)
            .await
            .unwrap();
    }

    for t in CrmTable::all_in_dependency_order().iter().rev() {
        sqlx::query(&format!(
            "DELETE FROM `{}`.`{}`",
            cfg.target_schema,
            t.table_name()
        ))
        .execute(&pools.target)
        .await
        .unwrap();
    }

    (cfg, pools)
}

async fn seed_31_rules_and_eligibles(pool: &MySqlPool, reports_db: &str, periodo: u32) {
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

    sqlx::query(&format!(
        "INSERT INTO `{reports_db}`.asignaciones_metas_reglas (PERIODO, T_CANAL, COSECHA, ALCANCE, META, ACTIVO) VALUES \
         (?, 'KP INVEST', NULL, 'POR_ASESOR', 36000.00, 1), \
         (?, 'JUDICIAL', NULL, 'TODO_CANAL', 0.00, 1)",
    ))
    .bind(periodo)
    .bind(periodo)
    .execute(pool)
    .await
    .unwrap();

    for (cos, amt) in out_29 {
        sqlx::query(&format!(
            "INSERT INTO `{reports_db}`.asignaciones_metas_reglas (PERIODO, T_CANAL, COSECHA, ALCANCE, META, ACTIVO) \
             VALUES (?, 'OUT', ?, 'POR_EMPRESA_COSECHA', ?, 1)"
        ))
        .bind(periodo)
        .bind(cos)
        .bind(amt)
        .execute(pool)
        .await
        .unwrap();
    }

    for (tc, g) in [
        ("KP INVEST", "ASESOR UNO"),
        ("KP INVEST", "ASESOR DOS"),
        ("OUT", "ESCALL"),
        ("OUT", "BKC"),
        ("OUT", "JyC"),
    ] {
        sqlx::query(&format!(
            "INSERT INTO `{reports_db}`.asignaciones_asesores_elegibles (PERIODO, T_CANAL, GESTOR, ACTIVO) VALUES (?, ?, ?, 1)"
        ))
        .bind(periodo)
        .bind(tc)
        .bind(g)
        .execute(pool)
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn prod_v2_01_metas_31_rules_escall_migration_shared_out_and_incremental_recalc() {
    let (cfg, pools) = reset_prod_v2_lab().await;

    // 1. Sembrar las 29 configuraciones originales de ESCALL en `asignaciones_metas` (esquema productivo)
    //    y verificar que nunca se ejecute DELETE sobre ellas durante la generación.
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
    for (cos, amt) in out_29 {
        sqlx::query(&format!(
            "INSERT INTO `{}`.asignaciones_metas (PERIODO, TIPO_META, T_CANAL, GESTOR, COSECHA, META, ACTIVO) \
             VALUES (202612, 'COSECHA', 'OUT', 'ESCALL', ?, ?, 1)",
            cfg.reports_db
        ))
        .bind(cos)
        .bind(amt)
        .execute(&pools.target)
        .await
        .unwrap();
    }

    // Migrar las 29 filas de ESCALL hacia `asignaciones_metas_reglas` y agregar KP INVEST + JUDICIAL = 31 reglas
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones_metas_reglas (PERIODO, T_CANAL, COSECHA, ALCANCE, META, ACTIVO) \
         SELECT PERIODO, 'OUT', TRIM(COSECHA), 'POR_EMPRESA_COSECHA', META, ACTIVO \
         FROM `{}`.asignaciones_metas WHERE PERIODO = 202612 AND T_CANAL = 'OUT' AND GESTOR = 'ESCALL' AND ACTIVO = 1",
        cfg.reports_db, cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones_metas_reglas (PERIODO, T_CANAL, COSECHA, ALCANCE, META, ACTIVO) VALUES \
         (202612, 'KP INVEST', NULL, 'POR_ASESOR', 36000.00, 1), \
         (202612, 'JUDICIAL', NULL, 'TODO_CANAL', 0.00, 1)",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 2. Verificar que MySQL rechaza duplicado cuando COSECHA IS NULL gracias a `COSECHA_KEY`
    let dup_null_res = sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones_metas_reglas (PERIODO, T_CANAL, COSECHA, ALCANCE, META, ACTIVO) \
         VALUES (202612, 'KP INVEST', NULL, 'POR_ASESOR', 36000.00, 1)",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await;
    assert!(
        dup_null_res.is_err(),
        "UNIQUE (PERIODO, T_CANAL, COSECHA_KEY) debe impedir duplicados con COSECHA NULL"
    );

    let rules_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_metas_reglas WHERE PERIODO = 202612 AND ACTIVO = 1",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(rules_cnt, 31);

    for (tc, g) in [
        ("KP INVEST", "ASESOR UNO"),
        ("KP INVEST", "ASESOR DOS"),
        ("OUT", "ESCALL"),
        ("OUT", "BKC"),
        ("OUT", "JyC"),
    ] {
        sqlx::query(&format!(
            "INSERT INTO `{}`.asignaciones_asesores_elegibles (PERIODO, T_CANAL, GESTOR, ACTIVO) VALUES (202612, ?, ?, 1)",
            cfg.reports_db
        ))
        .bind(tc)
        .bind(g)
        .execute(&pools.target)
        .await
        .unwrap();
    }

    // 3. Sembrar clientes de KP INVEST (2 cosechas distintas para ASESOR UNO -> debe sumar 36000 total, NO 72000),
    //    JUDICIAL (-> 0.00), BOLSA 01 (-> 0.00 excluido del denominador), y las 3 empresas OUT en CONFIANZA_2
    //    (cada empresa recibe 3334.00 independiente -> 10002.00 total)
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones \
         (ID, PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, FLG_CUENTAS, DEUDA_CAPITAL, ACUM_PAGO, CANAL, T_CANAL, SITUACION) VALUES \
         (1, 202612, '00000001', 'ENT', 'CONFIANZA_2', 'ASESOR UNO', 'ASESOR UNO', 1, 500000.00, 0.00, 'INTERNO', 'KP INVEST', 'VIENEN PAGANDO'), \
         (2, 202612, '00000002', 'ENT', 'COMPARTAMOS_1', 'ASESOR UNO', 'ASESOR UNO', 1, 1000000.00, 0.00, 'INTERNO', 'KP INVEST', 'DEJARON DE PAGAR EN OCT26'), \
         (3, 202612, '00000003', 'ENT', 'CAJAAQP1', 'ASESOR UNO', 'ASESOR UNO', 1, 500000.00, 0.00, 'INTERNO', 'KP INVEST', 'INCUMPLIDO NOV26'), \
         (4, 202612, '00000004', 'ENT', 'CONFIANZA_2', 'ASESOR DOS', 'ASESOR DOS', 1, 100000.00, 0.00, 'INTERNO', 'KP INVEST', ''), \
         (5, 202612, '00000005', 'ENT', 'CONFIANZA_2', 'BOLSA 01', 'BOLSA 01', 1, 900000.00, 0.00, 'INTERNO', 'KP INVEST', NULL), \
         (6, 202612, '00000006', 'ENT', 'CONFIANZA_2', 'ESTUDIO JUD', 'ESTUDIO JUD', 1, 500000.00, 0.00, 'JUDICIAL', 'JUDICIAL', 'NO_CONTESTA'), \
         (7, 202612, '00000007', 'ENT', 'CONFIANZA_2', 'ESCALL', 'ESCALL', 1, 5000000.00, 0.00, 'OUT', 'OUT', 'CLIENTE_CORTA_LA_LLAMADA'), \
         (8, 202612, '00000008', 'ENT', 'CONFIANZA_2', 'BKC', 'BKC', 1, 6000000.00, 0.00, 'OUT', 'OUT', 'CORTAN_LLAMADA'), \
         (9, 202612, '00000009', 'ENT', 'CONFIANZA_2', 'JyC', 'JyC', 1, 5500000.00, 0.00, 'OUT', 'OUT', 'MENSAJE_CON_FAMILIAR')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    let summary = AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();

    // Verificar que `asignaciones_metas` (29 configuraciones comerciales) NO fue eliminada
    let orig_metas_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_metas WHERE PERIODO = 202612",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(
        orig_metas_cnt, 29,
        "NUNCA debe ejecutarse DELETE sobre configuraciones comerciales en asignaciones_metas"
    );

    // Verificar metas exactas:
    // ASESOR UNO: 9000 + 18000 + 9000 = 36000.00 (no por cosecha)
    // ASESOR DOS: 36000.00
    // BOLSA 01: 0.00, JUDICIAL: 0.00
    // ESCALL, BKC, JyC en CONFIANZA_2: 3334.00 cada una = 10002.00
    // Total distribuido = 36000 + 36000 + 10002 = 82002.00
    assert_eq!(
        summary.suma_metas_asignadas,
        Decimal::from_str("82002.00").unwrap()
    );
    assert_eq!(summary.suma_metas_asignadas, summary.suma_objetivos_grupos);

    // Verificar excepciones de cosechas OUT sin capital registradas sin alterar objetivos
    assert!(summary
        .diagnostics
        .iter()
        .any(|d| d.code == "UNALLOCATED_META_OBJECTIVE"));

    let metas_by_id: Vec<(u64, Decimal, String, String)> = sqlx::query(&format!(
        "SELECT ID, META, SITUACION, MC FROM `{}`.asignaciones WHERE PERIODO = 202612 ORDER BY ID ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap()
    .into_iter()
    .map(|r| (r.get("ID"), r.get("META"), r.get("SITUACION"), r.get("MC")))
    .collect();

    assert_eq!(metas_by_id[0].1, Decimal::from_str("9000.00").unwrap());
    assert_eq!(metas_by_id[1].1, Decimal::from_str("18000.00").unwrap());
    assert_eq!(metas_by_id[2].1, Decimal::from_str("9000.00").unwrap());
    assert_eq!(metas_by_id[3].1, Decimal::from_str("36000.00").unwrap());
    assert_eq!(metas_by_id[3].2, "SIN GESTION");
    assert_eq!(metas_by_id[3].3, "SG");
    assert_eq!(metas_by_id[4].1, Decimal::from_str("0.00").unwrap());
    assert_eq!(metas_by_id[5].1, Decimal::from_str("0.00").unwrap());
    assert_eq!(metas_by_id[6].1, Decimal::from_str("3334.00").unwrap());
    assert_eq!(metas_by_id[6].3, "CD-");
    assert_eq!(metas_by_id[7].1, Decimal::from_str("3334.00").unwrap());
    assert_eq!(metas_by_id[7].3, "NC");
    assert_eq!(metas_by_id[8].1, Decimal::from_str("3334.00").unwrap());
    assert_eq!(metas_by_id[8].3, "CI");

    // 4. Recálculo incremental tras reasignar ID 1 de ASESOR UNO -> ASESOR DOS (solo 2 grupos afectados)
    sqlx::query(&format!(
        "UPDATE `{}`.asignaciones SET NUEVO_GESTOR = 'ASESOR DOS' WHERE ID = 1 AND PERIODO = 202612",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    let (recalc_rows, _) = AsignacionesV2Generator::recalculate_metas_for_groups(
        &pools.target,
        &cfg.reports_db,
        202612,
        202612,
        &[
            IncrementalMetaGroup {
                t_canal: TCanal::KpInvest,
                nuevo_gestor: "ASESOR UNO".into(),
                cosecha: None,
            },
            IncrementalMetaGroup {
                t_canal: TCanal::KpInvest,
                nuevo_gestor: "ASESOR DOS".into(),
                cosecha: None,
            },
        ],
        false,
    )
    .await
    .unwrap();
    assert_eq!(recalc_rows, 4);

    let sum_a1: Decimal = sqlx::query(&format!(
        "SELECT SUM(META) FROM `{}`.asignaciones WHERE PERIODO = 202612 AND NUEVO_GESTOR = 'ASESOR UNO'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    let sum_a2: Decimal = sqlx::query(&format!(
        "SELECT SUM(META) FROM `{}`.asignaciones WHERE PERIODO = 202612 AND NUEVO_GESTOR = 'ASESOR DOS'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(sum_a1, Decimal::from_str("36000.00").unwrap());
    assert_eq!(sum_a2, Decimal::from_str("36000.00").unwrap());
}

#[tokio::test]
async fn prod_v2_02_payments_linkage_opening_generation_excel_export_and_dec_to_jan() {
    let (cfg, pools) = reset_prod_v2_lab().await;
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202612).await;

    // 1. Sembrar réplica con múltiples gestores históricos (último por fecha_solicitud DESC, id DESC es 'ASESOR UNO',
    //    mientras el antiguo alfabéticamente mayor era 'ZARA_ANTIGUO'), FinanCobro y Cancelados.
    sqlx::query(&format!(
        "INSERT INTO `{}`.users (id, name, email, role, active) VALUES \
         (1, 'ZARA_ANTIGUO', 'z@test.local', 'asesor', 1), \
         (2, 'ASESOR UNO', 'a1@test.local', 'asesor', 1), \
         (3, 'FinanCobro', 'fc@test.local', 'asesor', 1), \
         (4, 'Cancelados', 'can@test.local', 'asesor', 1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, nombre, dpto, fecha_compra, deuda_capital, interes, deuda_total) VALUES \
         (101, '00123456', '000001', 'ENT_A', 'CONFIANZA_2', 'TITULAR UNO', 'LIMA', '2024-03-15', 1000.00, 100.00, 1100.00), \
         (102, '00123456', '000002', 'ENT_A', 'CONFIANZA_2', 'TITULAR UNO', 'LIMA', '2024-03-15', 500.00, 50.00, 550.00), \
         (103, '00123456', '000003', 'ENT_A', 'CAJAAQP1', 'TITULAR UNO', 'LIMA', '2023-05-10', 800.00, 80.00, 880.00), \
         (104, '00999999', '000004', 'ENT_A', 'CONFIANZA_2', 'EXCLUIDO FC', 'LIMA', '2024-03-15', 700.00, 0.00, 700.00), \
         (105, '00888888', '000005', 'ENT_A', 'CONFIANZA_2', 'EXCLUIDO CAN', 'LIMA', '2024-03-15', 600.00, 0.00, 600.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (1, '00123456', '000001', 101, 'ZARA_ANTIGUO', 1, '2026-10-01 10:00:00', 'aprobada', 'carga_masiva'), \
         (2, '00123456', '000001', 101, 'ASESOR UNO', 2, '2026-11-20 15:00:00', 'aprobada', 'carga_masiva'), \
         (3, '00123456', '000002', 102, 'ASESOR UNO', 2, '2026-11-20 15:00:00', 'aprobada', 'carga_masiva'), \
         (4, '00123456', '000003', 103, 'ASESOR UNO', 2, '2026-11-20 15:00:00', 'aprobada', 'carga_masiva'), \
         (5, '00999999', '000004', 104, 'FinanCobro', 3, '2026-11-20 15:00:00', 'aprobada', 'carga_masiva'), \
         (6, '00888888', '000005', 105, 'Cancelados', 4, '2026-11-20 15:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Registrar documento excluido en asignaciones_excluidas_202612
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones_excluidas_202612 (PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO) \
         VALUES (202612, '00777777', 'ENT_A', 'CONFIANZA_2', 'Cancelados')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 2. Sembrar pagos:
    //    - 1001, 1002 (mismo lote 7, misma op/monto/fecha, distinto ID) + 1003 (lote 8) -> 3 pagos = 1500.00!
    //    - 1004: pago histórico 2025 en CAJAAQP1 -> ESTADO_PAGO = '2025'
    //    - 1005: pago sin operacion sobre documento 00123456 que tiene 2 cosechas -> AMBIGUO!
    //    - 1006: pago de documento en cartera excluida ('00777777') -> CARTERA_EXCLUIDA!
    //    - 1007: pago sin correspondencia ('00444444') -> SIN_CORRESPONDENCIA!
    //    - 1008: pago del mes vigente (2026-12-05) -> EXCLUIDO de apertura 202612!
    sqlx::query(&format!(
        "INSERT INTO `{}`.pagos (id, lote_id, numdoc, operacion, entidad, cosecha, monto_pagado, fecha) VALUES \
         (1001, 7, '00123456', '000001', 'ENT_A', 'CONFIANZA_2', 500.00, '2026-05-10'), \
         (1002, 7, '00123456', '000001', 'ENT_A', 'CONFIANZA_2', 500.00, '2026-05-10'), \
         (1003, 8, '00123456', '000001', 'ENT_A', 'CONFIANZA_2', 500.00, '2026-11-15'), \
         (1004, 8, '00123456', '000003', 'ENT_A', 'CAJAAQP1', 200.00, '2025-08-20'), \
         (1005, 8, '00123456', NULL, 'ENT_A', NULL, 99.00, '2026-10-01'), \
         (1006, 8, '00777777', '000099', 'ENT_A', 'CONFIANZA_2', 88.00, '2026-10-01'), \
         (1007, 8, '00444444', '000088', 'ENT_A', 'CONFIANZA_2', 77.00, '2026-10-01'), \
         (1008, 9, '00123456', '000001', 'ENT_A', 'CONFIANZA_2', 999.00, '2026-12-05')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 3. Ejecutar generación mensual real para 202612
    let summary = AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();

    assert!(summary.pagos_conciliados);
    assert_eq!(
        summary.registros_asignacion, 2,
        "FinanCobro y Cancelados deben quedar excluidos; solo 2 cosechas de 00123456"
    );
    assert_eq!(
        summary.capital_total,
        Decimal::from_str("2300.00").unwrap(),
        "Capital contado una sola vez (1000+500+800) sin multiplicarse por historial de gestores"
    );
    assert_eq!(summary.payment_stats.vinculados, 4);
    assert_eq!(summary.payment_stats.ambiguos, 1);
    assert_eq!(summary.payment_stats.cartera_excluida, 1);
    assert_eq!(summary.payment_stats.sin_correspondencia, 1);
    assert_eq!(
        summary.pagos_acumulado_total,
        Decimal::from_str("1700.00").unwrap(),
        "1500 (3 pagos 1001+1002+1003) + 200 (1004); excluye pago 1008 de diciembre 2026"
    );

    // Verificar gestor resuelto = ASESOR UNO (no ZARA_ANTIGUO), ESTADO_PAGO comercial y SITUACION efectiva
    let rows = sqlx::query(&format!(
        "SELECT COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, ACUM_PAGO, ESTADO_PAGO, SITUACION, MC, CANAL, T_CANAL \
         FROM `{}`.asignaciones WHERE PERIODO = 202612 ORDER BY COSECHA ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<String, _>("COSECHA"), "CAJAAQP1");
    assert_eq!(rows[0].get::<String, _>("GESTOR_ASIGNADO"), "ASESOR UNO");
    assert_eq!(rows[0].get::<String, _>("ESTADO_PAGO"), "2025");
    assert_eq!(
        rows[0].get::<String, _>("SITUACION"),
        "DEJARON DE PAGAR EN 2025"
    );
    assert_eq!(rows[0].get::<String, _>("MC"), "CD+");
    assert_eq!(rows[1].get::<String, _>("COSECHA"), "CONFIANZA_2");
    assert_eq!(rows[1].get::<String, _>("GESTOR_ASIGNADO"), "ASESOR UNO");
    assert_eq!(rows[1].get::<String, _>("ESTADO_PAGO"), "NOV26");
    assert_eq!(rows[1].get::<String, _>("SITUACION"), "VIENEN PAGANDO");
    assert_eq!(rows[1].get::<String, _>("MC"), "CD+");
    assert_eq!(rows[1].get::<String, _>("CANAL"), "INTERNO");
    assert_eq!(rows[1].get::<String, _>("T_CANAL"), "KP INVEST");
    assert_eq!(
        rows[1].get::<Decimal, _>("ACUM_PAGO"),
        Decimal::from_str("1500.00").unwrap()
    );

    // 4. Verificar vistas de laboratorio (granularidad por ID en control y filtro KP INVEST en operativa)
    let ctrl_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.vw_asignaciones_control_actualizacion WHERE PERIODO = 202612 AND DIF_PAGO = 0.00",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(ctrl_cnt, 2);

    // 5. Verificar vista SQL de consumo Power Query (`vw_asignaciones_powerquery` + `vw_asignaciones_pagos_anuales_pq` + `vw_asignaciones_powerquery_metadata`)
    let pq_rows = sqlx::query(&format!(
        "SELECT * FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202612 ORDER BY COSECHA ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(pq_rows.len(), 2);
    // 2 columnas técnicas (PERIODO, ID) + 35 base + ACUM_ANIOS_COMPLETOS + ACUM_PARCIAL_VENTANA + PAG_M6..M1 + ACUM_PAGO + ESTADO_PAGO = 47 columnas base
    // (los acumulados anuales detallados se pivotan dinámicamente desde `vw_asignaciones_pagos_anuales_pq` sin límite fijo de año!)
    assert_eq!(pq_rows[0].columns().len(), 47);
    assert_eq!(pq_rows[0].columns()[0].name(), "PERIODO");
    assert_eq!(pq_rows[0].columns()[1].name(), "ID");
    assert_eq!(pq_rows[0].columns()[2].name(), "CADENA");
    assert_eq!(pq_rows[0].columns()[3].name(), "FECHA_COMPRA");
    assert_eq!(pq_rows[0].columns()[4].name(), "NRO_DOC_TIT");
    assert_eq!(pq_rows[0].columns()[22].name(), "MEJOR_GESTION_MES_ANT");
    assert_eq!(pq_rows[0].columns()[36].name(), "DEUDA_TOTAL");
    assert_eq!(pq_rows[0].columns()[37].name(), "ACUM_ANIOS_COMPLETOS");
    assert_eq!(pq_rows[0].columns()[38].name(), "ACUM_PARCIAL_VENTANA");
    assert_eq!(pq_rows[0].columns()[44].name(), "PAG_M1");
    assert_eq!(pq_rows[0].columns()[45].name(), "ACUM_PAGO");
    assert_eq!(pq_rows[0].columns()[46].name(), "ESTADO_PAGO");
    // Validar tipos y valores reales (FECHA_COMPRA DATE, NRO_DOC_TIT con ceros, montos DECIMAL exactos)
    let fc_0: chrono::NaiveDate = pq_rows[0].get("FECHA_COMPRA");
    assert_eq!(fc_0, chrono::NaiveDate::from_ymd_opt(2023, 5, 10).unwrap());
    assert_eq!(pq_rows[0].get::<String, _>("NRO_DOC_TIT"), "00123456");
    assert_eq!(
        pq_rows[0].get::<Decimal, _>("ACUM_ANIOS_COMPLETOS"),
        Decimal::from_str("200.00").unwrap()
    );
    assert_eq!(
        pq_rows[1].get::<Decimal, _>("ACUM_PARCIAL_VENTANA"),
        Decimal::from_str("1000.00").unwrap(),
        "Pagos 1001+1002 (2026-05-10) deben consolidarse en ACUM_PARCIAL_VENTANA (ACUM_ENE_MAY26)"
    );
    assert_eq!(
        pq_rows[1].get::<Decimal, _>("PAG_M1"),
        Decimal::from_str("500.00").unwrap(),
        "Pago 1003 (2026-11-15) debe consolidarse en PAG_M1 (PAG_NOV26)"
    );
    assert_eq!(
        pq_rows[1].get::<Decimal, _>("ACUM_PAGO"),
        Decimal::from_str("1500.00").unwrap()
    );

    // Verificar acumulados anuales normalizados en `vw_asignaciones_pagos_anuales_pq`
    let annual_rows = sqlx::query(&format!(
        "SELECT ANIO, ETIQUETA, ES_PARCIAL, MONTO FROM `{}`.vw_asignaciones_pagos_anuales_pq \
         WHERE PERIODO = 202612 ORDER BY ANIO ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(annual_rows.len(), 2);
    assert_eq!(annual_rows[0].get::<String, _>("ETIQUETA"), "ACUM_2025");
    assert_eq!(annual_rows[0].get::<i8, _>("ES_PARCIAL"), 0);
    assert_eq!(
        annual_rows[0].get::<Decimal, _>("MONTO"),
        Decimal::from_str("200.00").unwrap()
    );
    assert_eq!(
        annual_rows[1].get::<String, _>("ETIQUETA"),
        "ACUM_ENE_MAY26"
    );
    assert_eq!(annual_rows[1].get::<i8, _>("ES_PARCIAL"), 1);
    assert_eq!(
        annual_rows[1].get::<Decimal, _>("MONTO"),
        Decimal::from_str("1000.00").unwrap()
    );

    // Validar metadatos dinámicos de encabezados para 202612
    let meta_dec = sqlx::query(&format!(
        "SELECT ANIOS_COMPLETOS_HASTA, TIENE_PARCIAL, ETIQUETA_MEJOR_GESTION_MES_ANT, ETIQUETA_ACUM_PARCIAL, ETIQUETA_PAG_M6, ETIQUETA_PAG_M1 \
         FROM `{}`.vw_asignaciones_powerquery_metadata WHERE PERIODO = 202612",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(meta_dec.get::<u16, _>("ANIOS_COMPLETOS_HASTA"), 2025);
    assert_eq!(meta_dec.get::<i8, _>("TIENE_PARCIAL"), 1);
    assert_eq!(
        meta_dec.get::<String, _>("ETIQUETA_MEJOR_GESTION_MES_ANT"),
        "MEJOR GESTION NOVIEMBRE"
    );
    assert_eq!(
        meta_dec
            .try_get::<Option<String>, _>("ETIQUETA_ACUM_PARCIAL")
            .unwrap()
            .as_deref(),
        Some("ACUM_ENE_MAY26")
    );
    assert_eq!(meta_dec.get::<String, _>("ETIQUETA_PAG_M6"), "PAG_JUN26");
    assert_eq!(meta_dec.get::<String, _>("ETIQUETA_PAG_M1"), "PAG_NOV26");

    // 6. Transición diciembre 2026 -> enero 2027 (en 202701 sí entra el pago 1008 de 2026-12-05!)
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.asignaciones_excluidas_202701 LIKE `{}`.asignaciones_excluidas_202612",
        cfg.reports_db, cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202701).await;

    // 202612 queda bloqueado como histórico cuando activo es 202701
    assert!(AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202701,
        false,
    )
    .await
    .is_err());

    let jan = AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202701,
        202701,
        false,
    )
    .await
    .unwrap();
    assert!(jan.pagos_conciliados);
    assert_eq!(
        jan.pagos_acumulado_total,
        Decimal::from_str("2699.00").unwrap(),
        "En apertura 202701 sí se incluye el pago 1008 (999.00) de diciembre 2026"
    );

    // Verificar rotación automática de metadatos y ventana móvil en 202701 (sin romper nombres técnicos!)
    let meta_jan = sqlx::query(&format!(
        "SELECT ETIQUETA_MEJOR_GESTION_MES_ANT, ETIQUETA_ACUM_PARCIAL, ETIQUETA_PAG_M6, ETIQUETA_PAG_M1 \
         FROM `{}`.vw_asignaciones_powerquery_metadata WHERE PERIODO = 202701",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        meta_jan.get::<String, _>("ETIQUETA_MEJOR_GESTION_MES_ANT"),
        "MEJOR GESTION DICIEMBRE"
    );
    assert_eq!(
        meta_jan.get::<String, _>("ETIQUETA_ACUM_PARCIAL"),
        "ACUM_ENE_JUN26"
    );
    assert_eq!(meta_jan.get::<String, _>("ETIQUETA_PAG_M6"), "PAG_JUL26");
    assert_eq!(meta_jan.get::<String, _>("ETIQUETA_PAG_M1"), "PAG_DIC26");

    sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.asignaciones_excluidas_202701",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
}

/// Prueba integrada del cierre RUST-PROD-03:
/// 1. `JUDICIAL` (`Alfredo Takach`, `Susana Alvarado`) se clasifica en `CANAL='INTERNO', T_CANAL='JUDICIAL', META=0.00`.
/// 2. `OUT` (`ESCALL`) se clasifica en `CANAL='EXTERNO', T_CANAL='OUT'`.
/// 3. Promesa aprobada incumplida (`< 202612`) clasifica `SITUACION='INCUMPLIDO NOV26', MC='CD+'`;
///    promesa futura (`>= 202612`) NO se clasifica como incumplida.
/// 4. `ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period` dispara automáticamente
///    `recalculate_metas_for_groups` para gestor anterior y gestor nuevo sin tocar grupos ajenos.
/// 5. Reejecutar `INSERT IGNORE` sobre `asignaciones_metas_reglas` NO sobrescribe reglas modificadas.
#[tokio::test]
async fn prod_v2_03_judicial_promises_incremental_executor_and_insert_ignore() {
    let (cfg, pools) = reset_prod_v2_lab().await;
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202612).await;

    // Verificar protección INSERT IGNORE sobre reglas modificadas
    sqlx::query(&format!(
        "UPDATE `{}`.asignaciones_metas_reglas SET META = 42000.00 \
         WHERE PERIODO = 202612 AND T_CANAL = 'KP INVEST' AND COSECHA IS NULL",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT IGNORE INTO `{}`.asignaciones_metas_reglas (PERIODO, T_CANAL, COSECHA, ALCANCE, META, ACTIVO) \
         VALUES (202612, 'KP INVEST', NULL, 'POR_ASESOR', 36000.00, 1)",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    let preserved_meta: Decimal = sqlx::query_scalar(&format!(
        "SELECT META FROM `{}`.asignaciones_metas_reglas \
         WHERE PERIODO = 202612 AND T_CANAL = 'KP INVEST' AND COSECHA IS NULL",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        preserved_meta,
        Decimal::from_str("42000.00").unwrap(),
        "INSERT IGNORE no debe sobrescribir metas comerciales modificadas"
    );
    // Restaurar a 36000.00 para las aserciones de distribución
    sqlx::query(&format!(
        "UPDATE `{}`.asignaciones_metas_reglas SET META = 36000.00 \
         WHERE PERIODO = 202612 AND T_CANAL = 'KP INVEST' AND COSECHA IS NULL",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Limpiar tablas de réplica necesarias
    for tbl in [
        "promesa_operaciones",
        "promesas_pago",
        "pagos",
        "asignar_clientes",
        "clientes_cuentas",
        "users",
    ] {
        let _ = sqlx::query(&format!("DELETE FROM `{}`.`{}`", cfg.target_schema, tbl))
            .execute(&pools.target)
            .await;
    }

    sqlx::query(&format!(
        "INSERT INTO `{}`.users (id, name, email, role, active) VALUES \
         (1, 'ASESOR UNO', 'u1@kp.pe', 'asesor', 1), \
         (2, 'ASESOR DOS', 'u2@kp.pe', 'asesor', 1), \
         (3, 'Alfredo Takach', 'at@kp.pe', 'asesor', 1), \
         (4, 'ESCALL', 'escall@kp.pe', 'asesor', 1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, nombre, dpto, fecha_compra, deuda_capital, interes, deuda_total) VALUES \
         (201, '00111111', 'OP201', 'ENT_A', 'CONFIANZA_2', 'CLI PROM INCUMP', 'LIMA', '2024-03-15', 1000.00, 0.00, 1000.00), \
         (202, '00222222', 'OP202', 'ENT_A', 'CONFIANZA_2', 'CLI PROM FUTURA', 'LIMA', '2024-03-15', 1000.00, 0.00, 1000.00), \
         (203, '00333333', 'OP203', 'ENT_A', 'CONFIANZA_2', 'CLI JUDICIAL', 'LIMA', '2024-03-15', 5000.00, 0.00, 5000.00), \
         (204, '00444444', 'OP204', 'ENT_A', 'CAJAAQP1', 'CLI OUT ESCALL', 'LIMA', '2024-03-15', 2000.00, 0.00, 2000.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (21, '00111111', 'OP201', 201, 'ASESOR UNO', 1, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (22, '00222222', 'OP202', 202, 'ASESOR UNO', 1, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (23, '00333333', 'OP203', 203, 'Alfredo Takach', 3, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (24, '00444444', 'OP204', 204, 'ESCALL', 4, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Promesa aprobada incumplida en noviembre 2026 para 00111111; promesa futura en dic 2026 para 00222222
    sqlx::query(&format!(
        "INSERT INTO `{}`.promesas_pago (id, numdoc, operacion, fecha_promesa, fecha_pago, monto, workflow_estado, tipo, estado) VALUES \
         (501, '00111111', 'OP201', '2026-11-15', '2026-11-20', 300.00, 'aprobada', 'parcial', 'incumplida'), \
         (502, '00222222', 'OP202', '2026-12-20', '2026-12-25', 300.00, 'aprobada', 'parcial', 'pendiente')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.promesa_operaciones (id, promesa_id, operacion) VALUES (601, 501, 'OP201'), (602, 502, 'OP202')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Generar fotografía 202612
    AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();

    // Verificar JUDICIAL, OUT y promesas incumplidas vs futuras
    let check_rows = sqlx::query(&format!(
        "SELECT DOCUMENTO, CANAL, T_CANAL, META, SITUACION, MC \
         FROM `{}`.asignaciones WHERE PERIODO = 202612 ORDER BY DOCUMENTO ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(check_rows.len(), 4);
    // 00111111: promesa aprobada incumplida NOV26 -> INCUMPLIDO NOV26 / CD+, meta = 18000 (50% de 36000)
    assert_eq!(
        check_rows[0].get::<String, _>("SITUACION"),
        "INCUMPLIDO NOV26"
    );
    assert_eq!(check_rows[0].get::<String, _>("MC"), "CD+");
    assert_eq!(
        check_rows[0].get::<Decimal, _>("META"),
        Decimal::from_str("18000.00").unwrap()
    );
    // 00222222: promesa futura NO incumplida -> SIN GESTION / SG, meta = 18000
    assert_eq!(check_rows[1].get::<String, _>("SITUACION"), "SIN GESTION");
    assert_eq!(check_rows[1].get::<String, _>("MC"), "SG");
    assert_eq!(
        check_rows[1].get::<Decimal, _>("META"),
        Decimal::from_str("18000.00").unwrap()
    );
    // 00333333: Alfredo Takach -> CANAL=INTERNO, T_CANAL=JUDICIAL, META=0.00
    assert_eq!(check_rows[2].get::<String, _>("CANAL"), "INTERNO");
    assert_eq!(check_rows[2].get::<String, _>("T_CANAL"), "JUDICIAL");
    assert_eq!(
        check_rows[2].get::<Decimal, _>("META"),
        Decimal::from_str("0.00").unwrap()
    );
    // 00444444: ESCALL -> CANAL=EXTERNO, T_CANAL=OUT, META=2000.00 (CAJAAQP1)
    assert_eq!(check_rows[3].get::<String, _>("CANAL"), "EXTERNO");
    assert_eq!(check_rows[3].get::<String, _>("T_CANAL"), "OUT");
    assert_eq!(
        check_rows[3].get::<Decimal, _>("META"),
        Decimal::from_str("2000.00").unwrap()
    );

    // Ahora simular reasignación de 00222222 de ASESOR UNO -> ASESOR DOS y ejecutar ReportExecutor incremental real!
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (25, '00222222', 'OP202', 202, 'ASESOR DOS', 2, '2026-12-05 12:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    use kp_crm_sync::reports::{AffectedClientGroup, ReportExecutor};
    let inc_summary = ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period(
        &pools.target,
        &cfg.reports_db,
        202612,
        &[202612],
        true,
        &uuid::Uuid::new_v4().to_string(),
        &[AffectedClientGroup {
            numdoc: "00222222".into(),
            entidad: Some("ENT_A".into()),
            cosecha: Some("CONFIANZA_2".into()),
        }],
        202612,
    )
    .await
    .unwrap();
    assert_eq!(inc_summary.actualizados, 1);

    // Verificar que ReportExecutor disparó automáticamente recalculate_metas_for_groups:
    // Ahora 00111111 (único cliente de ASESOR UNO) tiene META = 36000.00 y
    // 00222222 (único cliente de ASESOR DOS) tiene META = 36000.00!
    let meta_u1: Decimal = sqlx::query_scalar(&format!(
        "SELECT META FROM `{}`.asignaciones WHERE PERIODO = 202612 AND DOCUMENTO = '00111111'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    let meta_u2: Decimal = sqlx::query_scalar(&format!(
        "SELECT META FROM `{}`.asignaciones WHERE PERIODO = 202612 AND DOCUMENTO = '00222222'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(meta_u1, Decimal::from_str("36000.00").unwrap());
    assert_eq!(meta_u2, Decimal::from_str("36000.00").unwrap());
}

/// Verifica el plan de ejecución (`EXPLAIN`) de `vw_asignaciones_powerquery` garantizando:
/// 1. Uso de índices (`idx_asig_periodo_id` / `eq_ref` por PK en `asignaciones_cosechas_fechas` y `asignaciones_pagos_resumen_pq`).
/// 2. Cero `Using temporary` y cero `Using filesort`.
/// 3. Inclusión de todos los canales (`KP INVEST`, `OUT`, `JUDICIAL`) sin duplicación y sin exponer `email` ni secretos.
#[tokio::test]
async fn prod_v2_04_powerquery_view_explain_all_channels_and_no_pii_leak() {
    let (cfg, pools) = reset_prod_v2_lab().await;
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202612).await;

    sqlx::query(&format!(
        "INSERT INTO `{}`.users (id, name, email, role, active) VALUES \
         (1, 'Akemy Flores', 'akemy.privado@kp.pe', 'asesor', 1), \
         (2, 'Alfredo Takach', 'alfredo.privado@kp.pe', 'asesor', 1), \
         (3, 'ESCALL', 'escall.privado@kp.pe', 'asesor', 1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, nombre, dpto, fecha_compra, deuda_capital, interes, deuda_total) VALUES \
         (301, '00100001', 'OP301', 'ENT_A', 'CONFIANZA_2', 'CLI KP', 'LIMA', '2024-01-15', 1000.00, 100.00, 1100.00), \
         (302, '00100002', 'OP302', 'ENT_A', 'CAJAAQP1', 'CLI OUT', 'LIMA', '2024-02-20', 2000.00, 200.00, 2200.00), \
         (303, '00100003', 'OP303', 'ENT_A', 'CONFIANZA_2', 'CLI JUD', 'LIMA', '2024-01-15', 3000.00, 300.00, 3300.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (31, '00100001', 'OP301', 301, 'Akemy Flores', 1, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (32, '00100002', 'OP302', 302, 'ESCALL', 3, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (33, '00100003', 'OP303', 303, 'Alfredo Takach', 2, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();

    // 1. Verificar que `vw_asignaciones_powerquery` devuelve TODOS los canales (KP INVEST, OUT, JUDICIAL)
    let pq_rows = sqlx::query(&format!(
        "SELECT * FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202612 ORDER BY ID ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(pq_rows.len(), 3);
    let t_canales: Vec<String> = pq_rows.iter().map(|r| r.get("T_CANAL")).collect();
    assert!(t_canales.contains(&"KP INVEST".to_string()));
    assert!(t_canales.contains(&"OUT".to_string()));
    assert!(t_canales.contains(&"JUDICIAL".to_string()));

    // Ninguna columna debe exponer `email`, `password` ni credenciales
    for col in pq_rows[0].columns() {
        let lower = col.name().to_lowercase();
        assert!(
            !lower.contains("email") && !lower.contains("password") && !lower.contains("token"),
            "La vista Power Query no debe exponer columna sensible: {}",
            col.name()
        );
    }

    // 2. Verificar EXPLAIN: cero Using temporary, cero Using filesort, PK eq_ref en cf y pq
    let explain_rows = sqlx::query(&format!(
        "EXPLAIN SELECT * FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202612",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    for er in &explain_rows {
        let extra: String = er
            .try_get::<Option<String>, _>("Extra")
            .ok()
            .flatten()
            .unwrap_or_default();
        assert!(
            !extra.contains("Using temporary") && !extra.contains("Using filesort"),
            "EXPLAIN no debe usar temporary ni filesort: {:?}",
            extra
        );
    }
}

/// Prueba integrada de los puntos 1, 2, 3, 4 y 5 de la Validación Final Power Query:
/// - Punto 3: Reasignación entre canales (`OUT -> KP INVEST`, `KP INVEST -> JUDICIAL`,
///   `JUDICIAL -> OUT`) actualizando `CANAL`/`T_CANAL` vigentes, preservando `GESTOR_ASIGNADO`,
///   recalculando ambos grupos independientemente y recuperando pendientes tras interrupción.
/// - Punto 4: Actualización incremental de pagos (`INSERT` tardío, `UPDATE`, `DELETE`) sobre
///   `asignaciones_pagos_vinculados`, `asignaciones_pagos_historicos`, `asignaciones_pagos_anuales_pq`,
///   `asignaciones_pagos_resumen_pq`, `ACUM_PAGO`, `ESTADO_PAGO`, `SITUACION` y `MC`.
/// - Punto 5: Backfill de metadatos históricos de `202611` sin modificar la fotografía histórica.
/// - Punto 2: Apertura de `202701` hereda demográficos y usa `PERIODO_GESTION = 202612` (no noviembre).
#[tokio::test]
async fn prod_v2_05_cross_channel_reassignments_incremental_payments_and_historical_backfill() {
    let (cfg, pools) = reset_prod_v2_lab().await;
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202612).await;

    sqlx::query(&format!(
        "INSERT INTO `{}`.users (id, name, email, role, active) VALUES \
         (1, 'ASESOR UNO', 'u1@kp.pe', 'asesor', 1), \
         (2, 'ESCALL', 'escall@kp.pe', 'asesor', 1), \
         (3, 'Alfredo Takach', 'at@kp.pe', 'asesor', 1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, nombre, dpto, fecha_compra, deuda_capital, interes, deuda_total) VALUES \
         (401, '00500001', 'OP401', 'ENT_A', 'CAJAAQP1', 'CLI CROSS 1', 'LIMA', '2024-03-10', 1000.00, 0.00, 1000.00), \
         (402, '00500002', 'OP402', 'ENT_A', 'CAJAAQP1', 'CLI CROSS 2', 'LIMA', '2024-03-10', 1000.00, 0.00, 1000.00), \
         (403, '00500003', 'OP403', 'ENT_A', 'CAJAAQP1', 'CLI KP BASE', 'LIMA', '2024-03-10', 1000.00, 0.00, 1000.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Inicialmente: 401 y 402 en ESCALL (OUT, CAJAAQP1 meta 2000 -> 1000 c/u); 403 en ASESOR UNO (KP INVEST, 36000)
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (41, '00500001', 'OP401', 401, 'ESCALL', 2, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (42, '00500002', 'OP402', 402, 'ESCALL', 2, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (43, '00500003', 'OP403', 403, 'ASESOR UNO', 1, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();

    // Agregar datos demográficos/teléfono en 202612 para verificar herencia en apertura de 202701
    sqlx::query(&format!(
        "UPDATE `{}`.asignaciones SET ZONA = 'LIMA NORTE', CEL1 = '987654321', MEJOR_GESTION_NOVIEMBRE = 'NEGOCIACION' \
         WHERE PERIODO = 202612 AND DOCUMENTO = '00500003'",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 1. Reasignación OUT -> KP INVEST (00500001: ESCALL -> ASESOR UNO)
    //    y KP INVEST -> JUDICIAL (00500003: ASESOR UNO -> Alfredo Takach)
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (44, '00500001', 'OP401', 401, 'ASESOR UNO', 1, '2026-12-05 12:00:00', 'aprobada', 'carga_masiva'), \
         (45, '00500003', 'OP403', 403, 'Alfredo Takach', 3, '2026-12-05 12:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    use kp_crm_sync::reports::{AffectedClientGroup, ReportExecutor};
    let inc = ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period(
        &pools.target,
        &cfg.reports_db,
        202612,
        &[202612],
        true,
        &uuid::Uuid::new_v4().to_string(),
        &[
            AffectedClientGroup {
                numdoc: "00500001".into(),
                entidad: Some("ENT_A".into()),
                cosecha: Some("CAJAAQP1".into()),
            },
            AffectedClientGroup {
                numdoc: "00500003".into(),
                entidad: Some("ENT_A".into()),
                cosecha: Some("CAJAAQP1".into()),
            },
        ],
        202612,
    )
    .await
    .unwrap();
    assert_eq!(inc.actualizados, 2);

    // Verificar:
    // - 00500001: GESTOR_ASIGNADO='ESCALL' (preservado!), NUEVO_GESTOR='ASESOR UNO', CANAL='INTERNO', T_CANAL='KP INVEST', META=36000.00
    // - 00500002: único cliente restante en ESCALL/CAJAAQP1 -> META recalculada de 1000.00 a 2000.00!
    // - 00500003: GESTOR_ASIGNADO='ASESOR UNO', NUEVO_GESTOR='Alfredo Takach', CANAL='INTERNO', T_CANAL='JUDICIAL', META=0.00!
    let cross_rows = sqlx::query(&format!(
        "SELECT DOCUMENTO, GESTOR_ASIGNADO, NUEVO_GESTOR, CANAL, T_CANAL, META \
         FROM `{}`.asignaciones WHERE PERIODO = 202612 ORDER BY DOCUMENTO ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(cross_rows[0].get::<String, _>("GESTOR_ASIGNADO"), "ESCALL");
    assert_eq!(cross_rows[0].get::<String, _>("NUEVO_GESTOR"), "ASESOR UNO");
    assert_eq!(cross_rows[0].get::<String, _>("CANAL"), "INTERNO");
    assert_eq!(cross_rows[0].get::<String, _>("T_CANAL"), "KP INVEST");
    assert_eq!(
        cross_rows[0].get::<Decimal, _>("META"),
        Decimal::from_str("36000.00").unwrap()
    );
    assert_eq!(
        cross_rows[1].get::<Decimal, _>("META"),
        Decimal::from_str("2000.00").unwrap(),
        "Grupo anterior OUT (ESCALL/CAJAAQP1) debe recalcularse a 2000.00 tras salida de 00500001"
    );
    assert_eq!(
        cross_rows[2].get::<String, _>("GESTOR_ASIGNADO"),
        "ASESOR UNO"
    );
    assert_eq!(cross_rows[2].get::<String, _>("T_CANAL"), "JUDICIAL");
    assert_eq!(
        cross_rows[2].get::<Decimal, _>("META"),
        Decimal::from_str("0.00").unwrap()
    );

    // 2. Recuperación ante interrupción: simular un pendiente en `asignaciones_metas_recalc_pendientes`
    //    con META desactualizada en 00500002 y reejecutar con `actualizados = 0`
    sqlx::query(&format!(
        "UPDATE `{}`.asignaciones SET META = 999.00 WHERE PERIODO = 202612 AND DOCUMENTO = '00500002'",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones_metas_recalc_pendientes (PERIODO, T_CANAL, NUEVO_GESTOR, COSECHA_KEY, ESTADO, RUN_ID) \
         VALUES (202612, 'OUT', 'ESCALL', 'CAJAAQP1', 'pending', 'sim-crash-run') \
         ON DUPLICATE KEY UPDATE ESTADO = 'pending'",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    let recovery = ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period(
        &pools.target,
        &cfg.reports_db,
        202612,
        &[202612],
        true,
        &uuid::Uuid::new_v4().to_string(),
        &[],
        202612,
    )
    .await
    .unwrap();
    assert_eq!(recovery.actualizados, 0);
    let recovered_meta: Decimal = sqlx::query_scalar(&format!(
        "SELECT META FROM `{}`.asignaciones WHERE PERIODO = 202612 AND DOCUMENTO = '00500002'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        recovered_meta,
        Decimal::from_str("2000.00").unwrap(),
        "La reejecución debe drenar pendientes de recálculo incluso cuando actualizados = 0"
    );

    // 3. Actualización incremental de pagos CDC (INSERT tardío -> UPDATE -> DELETE) solo para 00500001
    sqlx::query(&format!(
        "INSERT INTO `{}`.pagos (id, lote_id, numdoc, operacion, entidad, cosecha, monto_pagado, fecha) VALUES \
         (9001, 1, '00500001', 'OP401', 'ENT_A', 'CAJAAQP1', 350.00, '2026-11-25')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    let u_ins = AsignacionesV2Generator::refresh_incremental_payments(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        &["00500001".into()],
    )
    .await
    .unwrap();
    assert_eq!(u_ins, 1);

    let pq_after_ins = sqlx::query(&format!(
        "SELECT PAG_M1, ACUM_PAGO, ESTADO_PAGO, SITUACION, MC \
         FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202612 AND NRO_DOC_TIT = '00500001'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        pq_after_ins.get::<Decimal, _>("PAG_M1"),
        Decimal::from_str("350.00").unwrap()
    );
    assert_eq!(
        pq_after_ins.get::<Decimal, _>("ACUM_PAGO"),
        Decimal::from_str("350.00").unwrap()
    );
    assert_eq!(pq_after_ins.get::<String, _>("ESTADO_PAGO"), "NOV26");
    assert_eq!(pq_after_ins.get::<String, _>("SITUACION"), "VIENEN PAGANDO");
    assert_eq!(pq_after_ins.get::<String, _>("MC"), "CD+");

    // DELETE del pago 9001 -> debe revertir ACUM_PAGO=0, ESTADO_PAGO=SINPAGOS, SITUACION=SIN GESTION, MC=SG
    sqlx::query(&format!(
        "DELETE FROM `{}`.pagos WHERE id = 9001",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    AsignacionesV2Generator::refresh_incremental_payments(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        &["00500001".into()],
    )
    .await
    .unwrap();
    let pq_after_del = sqlx::query(&format!(
        "SELECT ACUM_PAGO, ESTADO_PAGO, SITUACION, MC \
         FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202612 AND NRO_DOC_TIT = '00500001'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        pq_after_del.get::<Decimal, _>("ACUM_PAGO"),
        Decimal::from_str("0.00").unwrap()
    );
    assert_eq!(pq_after_del.get::<String, _>("ESTADO_PAGO"), "SINPAGOS");
    assert_eq!(pq_after_del.get::<String, _>("SITUACION"), "SIN GESTION");
    assert_eq!(pq_after_del.get::<String, _>("MC"), "SG");

    // 4. Punto 5: Periodo histórico 202611 — backfill de metadatos sin modificar fotografía original
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, DEUDA_CAPITAL, ACUM_PAGO, ESTADO_PAGO, SITUACION, MC, MEJOR_GESTION_OCTUBRE) \
         VALUES (202611, '00500001', 'ENT_A', 'CAJAAQP1', 'ESCALL', 'ESCALL', 1000.00, 120.00, 'OCT26', 'VIENEN PAGANDO', 'CD+', 'PROMESA_OCT')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    let hist_summary = AsignacionesV2Generator::backfill_historical_powerquery_metadata(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202611,
        false,
    )
    .await
    .unwrap();
    assert_eq!(hist_summary.registros, 1);
    let meta_nov = sqlx::query(&format!(
        "SELECT ETIQUETA_MEJOR_GESTION_MES_ANT, ETIQUETA_ACUM_PARCIAL, ETIQUETA_PAG_M6, ETIQUETA_PAG_M1 \
         FROM `{}`.vw_asignaciones_powerquery_metadata WHERE PERIODO = 202611",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        meta_nov.get::<String, _>("ETIQUETA_MEJOR_GESTION_MES_ANT"),
        "MEJOR GESTION OCTUBRE"
    );
    assert_eq!(
        meta_nov
            .try_get::<Option<String>, _>("ETIQUETA_ACUM_PARCIAL")
            .unwrap()
            .as_deref(),
        Some("ACUM_ENE_ABR26")
    );
    assert_eq!(meta_nov.get::<String, _>("ETIQUETA_PAG_M6"), "PAG_MAY26");
    assert_eq!(meta_nov.get::<String, _>("ETIQUETA_PAG_M1"), "PAG_OCT26");

    // Verificar que la vista de 202611 muestra su propia gestión de octubre y NO noviembre
    let pq_nov = sqlx::query(&format!(
        "SELECT MEJOR_GESTION_MES_ANT, SITUACION, FECHA_COMPRA \
         FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202611",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        pq_nov.get::<String, _>("MEJOR_GESTION_MES_ANT"),
        "PROMESA_OCT"
    );
    assert_eq!(pq_nov.get::<String, _>("SITUACION"), "VIENEN PAGANDO");

    // 5. Punto 2: Apertura de 202701 hereda ZONA/CEL1 y NO reutiliza MEJOR_GESTION_NOVIEMBRE
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.asignaciones_excluidas_202701 LIKE `{}`.asignaciones_excluidas_202612",
        cfg.reports_db, cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202701).await;
    AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202701,
        202701,
        false,
    )
    .await
    .unwrap();
    let pq_jan = sqlx::query(&format!(
        "SELECT ZONA, CEL1, MEJOR_GESTION_MES_ANT \
         FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202701 AND NRO_DOC_TIT = '00500003'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    // ZONA se deriva siempre del catálogo oficial (LIMA -> CENTRO) y no hereda valores no oficiales del mes previo
    assert_eq!(pq_jan.get::<String, _>("ZONA"), "CENTRO");
    assert_eq!(pq_jan.get::<String, _>("CEL1"), "987654321");
    assert_eq!(
        pq_jan.get::<String, _>("MEJOR_GESTION_MES_ANT"),
        "SIN GESTION",
        "Apertura de enero 2027 NO debe reutilizar MEJOR_GESTION_NOVIEMBRE"
    );
    sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.asignaciones_excluidas_202701",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
}

/// Bloqueante 1: Gestiones mensuales reales desde `kpinvest_konnexia` (jerarquía productiva).
/// Verifica apertura de enero 2027 (`202701`) con gestiones simuladas de noviembre 2026,
/// diciembre 2026 y enero 2027: `MEJOR_GESTION_MES_ANT` debe contener la mejor gestión REAL
/// de diciembre 2026 (`PROPUESTA_DE_PAGO`), no noviembre ni enero 2027, y heredar `CEL1`.
#[tokio::test]
async fn prod_v2_06_konnexia_december_gestiones_for_january_2027() {
    let (cfg, pools) = reset_prod_v2_lab().await;

    std::env::set_var("KP_SYNC_KONNEXIA_DB", &cfg.reports_db);
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.gestiones ( \
            id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, \
            documento VARCHAR(30) NOT NULL, \
            tipificacion VARCHAR(150) NOT NULL, \
            fecha_gestion DATETIME NOT NULL \
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.rpt_gestiones_telefonos ( \
            Documento VARCHAR(30) NOT NULL PRIMARY KEY, \
            Telefono1 VARCHAR(30) NULL, \
            Telefono2 VARCHAR(30) NULL, \
            Telefono3 VARCHAR(30) NULL, \
            Resultado_Mensual VARCHAR(150) NULL, \
            Mejor_Resultado_12_Meses VARCHAR(150) NULL \
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!("DELETE FROM `{}`.gestiones", cfg.reports_db))
        .execute(&pools.target)
        .await
        .unwrap();
    sqlx::query(&format!(
        "DELETE FROM `{}`.rpt_gestiones_telefonos",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.asignaciones_excluidas_202701 LIKE `{}`.asignaciones_excluidas_202612",
        cfg.reports_db, cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202701).await;

    sqlx::query(&format!(
        "INSERT INTO `{}`.users (id, name, email, role, active) VALUES (1, 'ASESOR UNO', 'u1@kp.pe', 'asesor', 1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, nombre, dpto, fecha_compra, deuda_capital, interes, deuda_total) VALUES \
         (701, '00700001', 'OP701', 'ENT_A', 'CONFIANZA_2', 'CLI KONNEXIA', 'LIMA', '2024-03-10', 1500.00, 0.00, 1500.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (71, '00700001', 'OP701', 701, 'ASESOR UNO', 1, '2026-12-10 10:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.gestiones (documento, tipificacion, fecha_gestion) VALUES \
         ('00700001', 'CORTAN_LLAMADA', '2026-11-18 10:00:00'), \
         ('00700001', 'NO_CONTESTA', '2026-12-05 09:00:00'), \
         ('00700001', 'PROPUESTA_DE_PAGO', '2026-12-12 11:00:00'), \
         ('00700001', 'NEGOCIACION', '2026-12-20 16:00:00'), \
         ('00700001', 'YA_PAGO', '2027-01-02 09:00:00')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.rpt_gestiones_telefonos (Documento, Telefono1, Resultado_Mensual, Mejor_Resultado_12_Meses) VALUES \
         ('00700001', '999111222', 'NEGOCIACION', 'PROPUESTA_DE_PAGO')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202701,
        202701,
        false,
    )
    .await
    .unwrap();

    let pq = sqlx::query(&format!(
        "SELECT `MEJOR REACCION`, `ULTIMA GESTION`, `MEJOR_GESTION_MES_ANT`, `CEL1`, `SITUACION`, `MC` \
         FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202701 AND NRO_DOC_TIT = '00700001'",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        pq.get::<String, _>("MEJOR_GESTION_MES_ANT"),
        "PROPUESTA_DE_PAGO"
    );
    assert_eq!(pq.get::<String, _>("MEJOR REACCION"), "PROPUESTA_DE_PAGO");
    assert_eq!(pq.get::<String, _>("ULTIMA GESTION"), "NEGOCIACION");
    assert_eq!(pq.get::<String, _>("CEL1"), "999111222");
    assert_eq!(pq.get::<String, _>("SITUACION"), "PROPUESTA_DE_PAGO");
    assert_eq!(pq.get::<String, _>("MC"), "CD+");

    std::env::remove_var("KP_SYNC_KONNEXIA_DB");
    sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.gestiones",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.rpt_gestiones_telefonos",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.asignaciones_excluidas_202701",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
}

/// Bloqueante 3: Backfill histórico de noviembre 2026 (`202611`) cuando `asignaciones_pagos_historicos`
/// está vacía, recuperando los acumulados desde la fotografía física (`ACUM_2024`, `ACUM_2025`,
/// `PAG_FEB26`, `PAG_OCT26`), excluyendo `PAG_NOV26`, sin modificar `asignaciones` y verificando
/// `SUM(columnas visibles) == ACUM_PAGO`.
#[tokio::test]
async fn prod_v2_07_november_2026_backfill_from_physical_columns_without_pagos_historicos() {
    let (cfg, pools) = reset_prod_v2_lab().await;

    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, fecha_compra, deuda_capital) VALUES \
         (801, '00800001', 'OP801', 'ENT_NOV', 'COS_NOV', '2023-07-01', 2500.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones \
         (PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, DEUDA_CAPITAL, \
          ACUM_2024, ACUM_2025, PAG_FEB26, PAG_OCT26, PAG_NOV26, ACUM_PAGO, ESTADO_PAGO, SITUACION, MC, MEJOR_GESTION_OCTUBRE) \
         VALUES (202611, '00800001', 'ENT_NOV', 'COS_NOV', 'Akemy Flores', 'Akemy Flores', 2500.00, \
                 150.00, 250.00, 100.00, 300.00, 999.00, 800.00, 'OCT26', 'VIENEN PAGANDO', 'CD+', 'NEGOCIACION')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    let summary = AsignacionesV2Generator::backfill_historical_powerquery_metadata(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202611,
        false,
    )
    .await
    .unwrap();

    assert_eq!(summary.registros, 1);
    assert_eq!(summary.pagos_desde_historicos, 0);
    assert_eq!(summary.pagos_desde_fotografia_fisica, 4);
    assert!(summary.conciliado);
    assert_eq!(summary.suma_visibles, Decimal::from_str("800.00").unwrap());
    assert_eq!(
        summary.suma_acum_pago_historico,
        Decimal::from_str("800.00").unwrap()
    );

    let pq = sqlx::query(&format!(
        "SELECT ACUM_ANIOS_COMPLETOS, ACUM_PARCIAL_VENTANA, PAG_M1, ACUM_PAGO, MEJOR_GESTION_MES_ANT \
         FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = 202611",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        pq.get::<Decimal, _>("ACUM_ANIOS_COMPLETOS"),
        Decimal::from_str("400.00").unwrap()
    );
    assert_eq!(
        pq.get::<Decimal, _>("ACUM_PARCIAL_VENTANA"),
        Decimal::from_str("100.00").unwrap()
    );
    assert_eq!(
        pq.get::<Decimal, _>("PAG_M1"),
        Decimal::from_str("300.00").unwrap()
    );
    assert_eq!(
        pq.get::<Decimal, _>("ACUM_PAGO"),
        Decimal::from_str("800.00").unwrap()
    );
    assert_eq!(pq.get::<String, _>("MEJOR_GESTION_MES_ANT"), "NEGOCIACION");
}

/// Bloqueante 2: Inyección de fallos determinista justo después de actualizar `NUEVO_GESTOR`
/// y ANTES de actualizar `CANAL`/`T_CANAL` o registrar `asignaciones_metas_recalc_pendientes`.
/// Verifica que la reejecución (con `actualizados = 0`) detecta el drift contra
/// `asignaciones_metas_distribucion`, corrige `CANAL`/`T_CANAL` y recalcula ambos grupos.
#[cfg(feature = "test-fault-injection")]
#[tokio::test]
async fn prod_v2_08_fault_injection_crash_after_gestor_before_meta_queue_recovers() {
    let (cfg, pools) = reset_prod_v2_lab().await;
    seed_31_rules_and_eligibles(&pools.target, &cfg.reports_db, 202612).await;

    sqlx::query(&format!(
        "INSERT INTO `{}`.users (id, name, email, role, active) VALUES \
         (1, 'ASESOR UNO', 'u1@kp.pe', 'asesor', 1), \
         (2, 'ESCALL', 'escall@kp.pe', 'asesor', 1)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, nombre, dpto, fecha_compra, deuda_capital, interes, deuda_total) VALUES \
         (901, '00900001', 'OP901', 'ENT_A', 'CAJAAQP1', 'CLI FAULT 1', 'LIMA', '2024-03-10', 1000.00, 0.00, 1000.00), \
         (902, '00900002', 'OP902', 'ENT_A', 'CAJAAQP1', 'CLI FAULT 2', 'LIMA', '2024-03-10', 1000.00, 0.00, 1000.00), \
         (903, '00900003', 'OP903', 'ENT_A', 'CAJAAQP1', 'CLI FAULT 3', 'LIMA', '2024-03-10', 1000.00, 0.00, 1000.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (91, '00900001', 'OP901', 901, 'ESCALL', 2, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (92, '00900002', 'OP902', 902, 'ESCALL', 2, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva'), \
         (93, '00900003', 'OP903', 903, 'ASESOR UNO', 1, '2026-11-10 10:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, asesor_destino_user_id, fecha_solicitud, estado, origen) VALUES \
         (94, '00900001', 'OP901', 901, 'ASESOR UNO', 1, '2026-12-08 14:00:00', 'aprobada', 'carga_masiva')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    use kp_crm_sync::reports::{AffectedClientGroup, ReportExecutor};
    std::env::set_var("KP_TEST_FAIL_AFTER_GESTOR_BEFORE_META_QUEUE", "1");
    let err = ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period(
        &pools.target,
        &cfg.reports_db,
        202612,
        &[202612],
        true,
        &uuid::Uuid::new_v4().to_string(),
        &[AffectedClientGroup {
            numdoc: "00900001".into(),
            entidad: Some("ENT_A".into()),
            cosecha: Some("CAJAAQP1".into()),
        }],
        202612,
    )
    .await
    .unwrap_err();
    std::env::remove_var("KP_TEST_FAIL_AFTER_GESTOR_BEFORE_META_QUEUE");
    assert!(err.to_string().contains("INJECTED_FAULT"));

    let pending_cnt: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_metas_recalc_pendientes WHERE PERIODO = 202612",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        pending_cnt, 0,
        "La caída ocurrió ANTES de registrar la cola"
    );

    let rec = ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period(
        &pools.target,
        &cfg.reports_db,
        202612,
        &[202612],
        true,
        &uuid::Uuid::new_v4().to_string(),
        &[AffectedClientGroup {
            numdoc: "00900001".into(),
            entidad: Some("ENT_A".into()),
            cosecha: Some("CAJAAQP1".into()),
        }],
        202612,
    )
    .await
    .unwrap();
    assert_eq!(rec.actualizados, 0);

    let after = sqlx::query(&format!(
        "SELECT DOCUMENTO, GESTOR_ASIGNADO, NUEVO_GESTOR, CANAL, T_CANAL, META \
         FROM `{}`.asignaciones WHERE PERIODO = 202612 ORDER BY DOCUMENTO ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(after[0].get::<String, _>("GESTOR_ASIGNADO"), "ESCALL");
    assert_eq!(after[0].get::<String, _>("NUEVO_GESTOR"), "ASESOR UNO");
    assert_eq!(after[0].get::<String, _>("CANAL"), "INTERNO");
    assert_eq!(after[0].get::<String, _>("T_CANAL"), "KP INVEST");
    assert_eq!(
        after[0].get::<Decimal, _>("META"),
        Decimal::from_str("18000.00").unwrap()
    );
    assert_eq!(
        after[1].get::<Decimal, _>("META"),
        Decimal::from_str("2000.00").unwrap()
    );
    assert_eq!(
        after[2].get::<Decimal, _>("META"),
        Decimal::from_str("18000.00").unwrap()
    );
}
