use kp_crm_sync::audit::AuditLogger;
use kp_crm_sync::cdc::consumer::MariaDbCdcV3Reader;
use kp_crm_sync::config::{AppConfig, CdcProtocol};
use kp_crm_sync::database::DbPools;
use kp_crm_sync::domain::manifest::ManifestV3;
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::reports::{IncrementalReportResolver, PeriodManager, ReportExecutor};
use kp_crm_sync::sync::SyncEngine;
use sqlx::mysql::MySqlPoolOptions;
use sqlx::{MySqlPool, Row};
use std::collections::BTreeMap;

fn previous_period(periodo: u32) -> u32 {
    let year = periodo / 100;
    let month = periodo % 100;
    if month <= 1 {
        (year - 1) * 100 + 12
    } else {
        year * 100 + (month - 1)
    }
}

async fn ensure_excluidas_table(pool: &MySqlPool, reports_db: &str, periodo: u32) {
    let tbl = PeriodManager::exclusions_table_name(periodo);
    if tbl == "asignaciones_excluidas_202612" {
        return;
    }
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{reports_db}`.`{tbl}` LIKE `{reports_db}`.asignaciones_excluidas_202612"
    ))
    .execute(pool)
    .await
    .unwrap();
}

fn reports_lab_config() -> AppConfig {
    let source_url = std::env::var("KP_CDC16_SOURCE_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_source:source_secret_pass@127.0.0.1:13306/kp_crm_cdc16_testing".into()
    });
    let target_url = std::env::var("KP_CDC16_TARGET_URL").unwrap_or_else(|_| {
        "mysql://kp_sync_target:target_secret_pass@127.0.0.1:23306/kp_crm_replica_v16_test".into()
    });
    let source_db_name = kp_crm_sync::config::extract_db_name_from_url(&source_url)
        .unwrap_or_else(|| "kp_crm_cdc16_testing".into());
    let active_period = PeriodManager::current_period_lima();
    let hist_period = previous_period(active_period);

    AppConfig {
        protocol: CdcProtocol::V3,
        environment: "local".into(),
        allow_apply: true,
        log_format: "text".into(),
        periodo_activo: active_period,
        enabled_periods: vec![hist_period, active_period],
        execute_reports: true,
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
        authorized_source_dbs: vec!["kp_crm_cdc16_testing".into()],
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

async fn reset_reports_lab() -> (AppConfig, DbPools) {
    let cfg = reports_lab_config();
    let pools = DbPools::init(&cfg).await.unwrap();
    let manifest = ManifestV3::get();
    sqlx::query(
        "UPDATE crm_sync_state_v3 SET capture_active = 1, manifest_sha256 = ? WHERE id = 1",
    )
    .bind(&manifest.sha256)
    .execute(&pools.source)
    .await
    .unwrap();

    for table in CrmTable::all_in_dependency_order().iter().rev() {
        sqlx::query(&format!("DELETE FROM `{}`", table.table_name()))
            .execute(&pools.source)
            .await
            .unwrap();
        sqlx::query(&format!(
            "DELETE FROM `{}`.`{}`",
            cfg.target_schema,
            table.table_name()
        ))
        .execute(&pools.target)
        .await
        .unwrap();
    }
    sqlx::query("DELETE FROM crm_sync_dirty_v3")
        .execute(&pools.source)
        .await
        .unwrap();

    for ct in [
        "crm_sync_cdc_revisions",
        "crm_sync_cambios",
        "crm_sync_reportes_pendientes",
        "crm_sync_runs",
        "crm_sync_locks",
        "crm_sync_state_local",
    ] {
        sqlx::query(&format!("DELETE FROM `{}`.`{}`", cfg.control_db, ct))
            .execute(&pools.target)
            .await
            .unwrap();
    }

    let active_exc_tbl = PeriodManager::exclusions_table_name(cfg.periodo_activo);
    ensure_excluidas_table(&pools.target, &cfg.reports_db, cfg.periodo_activo).await;
    for rt in [
        "asignaciones",
        "asignaciones_excluidas_202612",
        active_exc_tbl.as_str(),
        "asignaciones_log_gestores",
    ] {
        sqlx::query(&format!("DELETE FROM `{}`.`{}`", cfg.reports_db, rt))
            .execute(&pools.target)
            .await
            .unwrap();
    }

    let state = MariaDbCdcV3Reader::new(pools.source.clone())
        .get_state_v3()
        .await
        .unwrap();
    let mut tx = pools.target.begin().await.unwrap();
    AuditLogger::set_local_baseline_tx_v3(
        &mut tx,
        &cfg.control_db,
        &state.epoch,
        &state.manifest_sha256,
        None,
        None,
        Some("reports lab baseline"),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    (cfg, pools)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AsignacionRowSnapshot {
    id: u64,
    periodo: i32,
    documento: String,
    entidad: Option<String>,
    cosecha: Option<String>,
    gestor_asignado: String,
    nuevo_gestor: Option<String>,
    flg_cuentas: i32,
    deuda_capital: String,
    acum_pago: String,
}

async fn snapshot_asignaciones(
    pool: &MySqlPool,
    reports_db: &str,
) -> BTreeMap<u64, AsignacionRowSnapshot> {
    let rows = sqlx::query(&format!(
        "SELECT ID, PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, FLG_CUENTAS, CAST(DEUDA_CAPITAL AS CHAR) AS DC, CAST(ACUM_PAGO AS CHAR) AS AP FROM `{reports_db}`.asignaciones ORDER BY ID ASC"
    ))
    .fetch_all(pool)
    .await
    .unwrap();

    let mut map = BTreeMap::new();
    for r in rows {
        let id: u64 = r.get("ID");
        map.insert(
            id,
            AsignacionRowSnapshot {
                id,
                periodo: r.get("PERIODO"),
                documento: r.get("DOCUMENTO"),
                entidad: r.get("ENTIDAD"),
                cosecha: r.get("COSECHA"),
                gestor_asignado: r.get("GESTOR_ASIGNADO"),
                nuevo_gestor: r.get("NUEVO_GESTOR"),
                flg_cuentas: r.get("FLG_CUENTAS"),
                deuda_capital: r.get("DC"),
                acum_pago: r.get("AP"),
            },
        );
    }
    map
}

#[tokio::test]
async fn report_01_equivalence_full_vs_incremental_crud_and_rules() {
    let (mut cfg, pools) = reset_reports_lab().await;
    // Primero sincronizar sin ejecutar reportes para simular estado inicial, luego ejecutar reportes incrementalmente
    cfg.execute_reports = false;

    // 1. Estado base en CRM origen
    sqlx::query(
        "INSERT INTO users (id,name,email,role,password) VALUES \
         (1,'Ana\u{00A0}Perez ','ana@t.test','asesor','pw'), \
         (2,'Luis Silva','luis@t.test','asesor','pw'), \
         (3,'   ','vacio@t.test','asesor','pw')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO clientes_cuentas (id,numdoc,operacion,entidad,cosecha,deuda_capital) VALUES \
         (10,'00010001','OP-1','BCP','2026-01',100.00), \
         (11,'00010001','OP-2','BCP','2026-01',200.00), \
         (12,'00010002','OP-DUP','BBVA','2026-01',300.00), \
         (13,'00010002','OP-DUP','IBK','2026-02',400.00), \
         (14,'00010003','OP-FB','BCP','2026-01',500.00), \
         (15,'00010004','OP-MV','BCP','2026-01',600.00), \
         (16,'00010004','OP-OTH','BCP','2026-09',700.00)",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado) VALUES \
         (100,10,'00010001','OP-1',1,'Ana Perez','2026-12-01 08:00:00','aprobada'), \
         (101,11,'00010001','OP-2',1,'Ana Perez','2026-12-01 08:00:00','aprobada'), \
         (102,12,'00010002','OP-DUP',1,'Ana Perez','2026-12-01 08:00:00','aprobada'), \
         (103,NULL,'00010002','OP-DUP',2,'Luis Silva','2026-12-01 09:00:00','aprobada'), \
         (104,13,'00010002','OP-DUP',2,'Luis Silva','2026-12-01 08:00:00','aprobada'), \
         (105,NULL,'00010003','OP-FB',2,'Luis Silva',NULL,'aprobada'), \
         (106,NULL,'00010003','OP-FB',1,'Ana Perez','2026-12-01 07:00:00','aprobada'), \
         (107,NULL,'00010003','OP-FB',2,'Luis Silva','2026-12-01 10:00:00','rechazada'), \
         (108,15,'00010004','OP-MV',1,'Ana Perez','2026-12-01 08:00:00','aprobada'), \
         (110,16,'00010004','OP-OTH',2,'Luis Silva','2026-12-01 08:00:00','aprobada')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    // Limpiar cola inicial y poblar cartera sintética en periodo activo + periodo histórico
    let active_period = cfg.periodo_activo;
    let hist_period = previous_period(active_period);
    sqlx::query(&format!(
        "DELETE FROM `{}`.crm_sync_reportes_pendientes",
        cfg.control_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES \
         (1,?,'00010001','BCP','2026-01','HIST_1','Ana Perez',2,300.00,10.00), \
         (2,?,'00010002','BBVA','2026-01','HIST_2','Ana Perez',1,300.00,20.00), \
         (3,?,'00010002','IBK','2026-02','HIST_3','Luis Silva',1,400.00,30.00), \
         (4,?,'00010003','BCP','2026-01','HIST_4','Ana Perez',1,500.00,40.00), \
         (5,?,'00010004','BCP','2026-01','HIST_5','Ana Perez',1,600.00,50.00), \
         (6,?,'00010004','BCP','2026-09','HIST_6','Luis Silva',1,700.00,60.00), \
         (7,?,'00010001','BCP','2026-01','HIST_OLD','HIST_OLD',2,300.00,99.00)",
        cfg.reports_db
    ))
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .bind(hist_period)
    .execute(&pools.target)
    .await
    .unwrap();

    // 2. Mutaciones combinadas en CRM (INSERT, UPDATE en users y asignar_clientes, UPDATE/INSERT en clientes_cuentas)
    // 2a. Cambiar nombre de user 1 ('Ana Perez' -> 'Ana\u{00A0}Perez\u{00A0}V2') -> afecta a 00010001 (BCP), 00010002 (BBVA), 00010003 (BCP), 00010004 (BCP 2026-01)
    sqlx::query("UPDATE users SET name = 'Ana\u{00A0}Perez\u{00A0}V2 ' WHERE id = 1")
        .execute(&pools.source)
        .await
        .unwrap();
    // 2b. Reasignar cuenta 11 (la segunda de 00010001) a Luis Silva? No, mantener mismo gestor o probar transición a otro gestor en todas las cuentas:
    // Agregar nueva asignación aprobada con fecha más reciente para OP-FB de 00010003 -> gana Luis Silva sobre id=106!
    sqlx::query(
        "INSERT INTO asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado) \
         VALUES (109,NULL,'00010003','OP-FB',2,'Luis Silva','2026-12-01 11:00:00','aprobada')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    // 2c. Mover cuenta 15 de cosecha '2026-01' -> '2026-09' y reemplazar cuenta en '2026-01' con cuenta 16 asignada a Luis Silva
    sqlx::query("UPDATE clientes_cuentas SET cosecha = '2026-09' WHERE id = 15")
        .execute(&pools.source)
        .await
        .unwrap();
    // Esperamos exception en 2026-09 si tiene 2 cuentas vs FLG_CUENTAS=1; mantengamos 1 cuenta moviendo una nueva sin conflicto:
    // Reasignemos cuenta 15 de vuelta y probemos DELETE de cuenta duplicada o cambio limpio en 00010004 ('2026-01') -> Luis Silva
    sqlx::query("UPDATE clientes_cuentas SET cosecha = '2026-01' WHERE id = 15")
        .execute(&pools.source)
        .await
        .unwrap();
    sqlx::query("UPDATE asignar_clientes SET asesor_destino_user_id = 2, name = 'Luis Silva', fecha_solicitud = '2026-12-01 12:00:00' WHERE id = 108")
        .execute(&pools.source)
        .await
        .unwrap();

    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    // Guardar imagen pre-reporte para comparar full SP vs incremental SP desde el mismo estado inicial
    let pre_snapshot = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;

    // Ejecutar ruta incremental vía cola persistida + resolver crm_sync_cambios
    cfg.execute_reports = true;
    let processed = ReportExecutor::process_pending_reports_incremental(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        cfg.execute_reports,
        true,
    )
    .await
    .unwrap();
    assert!(processed > 0);
    let inc_snapshot = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;

    // Verificar invariantes no negociables en destino
    assert_eq!(
        inc_snapshot[&1].nuevo_gestor.as_deref(),
        Some("Ana Perez V2")
    );
    assert_eq!(
        inc_snapshot[&2].nuevo_gestor.as_deref(),
        Some("Ana Perez V2")
    );
    assert_eq!(inc_snapshot[&3].nuevo_gestor.as_deref(), Some("Luis Silva"));
    assert_eq!(inc_snapshot[&4].nuevo_gestor.as_deref(), Some("Luis Silva"));
    assert_eq!(inc_snapshot[&5].nuevo_gestor.as_deref(), Some("Luis Silva"));
    assert_eq!(inc_snapshot[&6].nuevo_gestor.as_deref(), Some("Luis Silva")); // grupo distinto (2026-09) intacto
    assert_eq!(inc_snapshot[&7].nuevo_gestor.as_deref(), Some("HIST_OLD")); // periodo histórico 202611 intacto
    for (id, before) in &pre_snapshot {
        let after = &inc_snapshot[id];
        assert_eq!(after.gestor_asignado, before.gestor_asignado);
        assert_eq!(after.flg_cuentas, before.flg_cuentas);
        assert_eq!(after.deuda_capital, before.deuda_capital);
        assert_eq!(after.acum_pago, before.acum_pago);
    }

    // Restaurar pre_snapshot y ejecutar procedimiento completo de referencia sp_refresh_nuevo_gestor
    for row in pre_snapshot.values() {
        sqlx::query(&format!(
            "UPDATE `{}`.asignaciones SET NUEVO_GESTOR = ? WHERE ID = ?",
            cfg.reports_db
        ))
        .bind(&row.nuevo_gestor)
        .bind(row.id)
        .execute(&pools.target)
        .await
        .unwrap();
    }
    sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor(?, 1)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_all(&pools.target)
    .await
    .unwrap();
    let full_snapshot = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;

    assert_eq!(
        inc_snapshot, full_snapshot,
        "Equivalencia estricta fila por fila entre procedimiento incremental y procedimiento completo"
    );

    // Verificar auditoría en asignaciones_log_gestores
    let logs: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_log_gestores WHERE periodo = ?",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(logs, 8); // 4 actualizaciones incrementales + 4 del full
}

#[tokio::test]
async fn report_02_exclusions_and_exceptions_equivalence() {
    let (mut cfg, pools) = reset_reports_lab().await;
    cfg.execute_reports = false;

    sqlx::query(
        "INSERT INTO users (id,name,email,role,password) VALUES \
         (1,'Maria Gomez','m@t.test','asesor','pw'), \
         (2,'Cancelados','c@t.test','asesor','pw'), \
         (3,'Consorcio De Abogados Del Perú','ca@t.test','asesor','pw'), \
         (4,'Recupera Asociados','ra@t.test','asesor','pw'), \
         (5,'Carlos Vega','cv@t.test','asesor','pw')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO clientes_cuentas (id,numdoc,operacion,entidad,cosecha) VALUES \
         (1,'DOC-EXC','OP-1','BCP','2026-01'), \
         (2,'DOC-REINC','OP-2','BCP','2026-01'), \
         (3,'DOC-MULT','OP-3A','BCP','2026-01'), \
         (4,'DOC-MULT','OP-3B','BCP','2026-01'), \
         (5,'DOC-SINASIG','OP-4','BCP','2026-01'), \
         (6,'DOC-CTAS','OP-5','BCP','2026-01'), \
         (7,'DOC-VALID','OP-6','BCP','2026-01')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado) VALUES \
         (1,1,'DOC-EXC','OP-1',2,'Cancelados','2026-12-01 10:00:00','aprobada'), \
         (2,2,'DOC-REINC','OP-2',1,'Maria Gomez','2026-12-01 10:00:00','aprobada'), \
         (3,3,'DOC-MULT','OP-3A',1,'Maria Gomez','2026-12-01 10:00:00','aprobada'), \
         (4,4,'DOC-MULT','OP-3B',5,'Carlos Vega','2026-12-01 10:00:00','aprobada'), \
         (5,6,'DOC-CTAS','OP-5',1,'Maria Gomez','2026-12-01 10:00:00','aprobada'), \
         (6,7,'DOC-VALID','OP-6',5,'Carlos Vega','2026-12-01 10:00:00','aprobada')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    let sync_sum = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    let active_period = cfg.periodo_activo;
    let exc_table = PeriodManager::exclusions_table_name(active_period);
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES \
         (10,?,'DOC-EXC','BCP','2026-01','Maria Gomez','Maria Gomez',1,100.00,0.00), \
         (11,?,'DOC-MULT','BCP','2026-01','Maria Gomez','Maria Gomez',2,200.00,0.00), \
         (12,?,'DOC-SINASIG','BCP','2026-01','Maria Gomez','Maria Gomez',1,100.00,0.00), \
         (13,?,'DOC-CTAS','BCP','2026-01','Maria Gomez','Maria Gomez',2,100.00,0.00), \
         (14,?,'DOC-VALID','BCP','2026-01','Maria Gomez','Maria Gomez',1,150.00,0.00)",
        cfg.reports_db
    ))
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.`{}` (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES \
         (20,?,'DOC-REINC','BCP','2026-01','Cancelados','Cancelados',1,100.00,0.00)",
        cfg.reports_db, exc_table
    ))
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    // 1. Simulación debe detectar las 5 excepciones exactas + 1 cambio válido y clasificarlos igual que el procedimiento completo
    let dry_summary = ReportExecutor::refresh_incremental_for_run_ids(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        active_period,
        &cfg.enabled_periods,
        false,
        &[sync_sum.run_id.to_string()],
    )
    .await
    .unwrap();
    assert_eq!(dry_summary.excepciones, 5, "summary={dry_summary:?}");
    assert_eq!(dry_summary.cambios_detectados, 1);
    assert_eq!(dry_summary.resultado, "REQUIERE REVISION");

    let arr = dry_summary.excepciones_json.as_array().unwrap();
    let acciones: BTreeMap<String, String> = arr
        .iter()
        .map(|v| {
            (
                v["documento"].as_str().unwrap().to_string(),
                v["accion"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(acciones["DOC-EXC"], "EXCLUIR");
    assert_eq!(acciones["DOC-REINC"], "REINCORPORAR");
    assert_eq!(acciones["DOC-MULT"], "REVISAR OPERACIONES");
    assert_eq!(acciones["DOC-SINASIG"], "REVISAR ASIGNACION");
    assert_eq!(acciones["DOC-CTAS"], "REVISAR CUENTAS");

    // 2. En modo apply=1 debe aplicar los cambios válidos (DOC-VALID) aunque existan excepciones,
    //    y persistir las excepciones en crm_sync_reportes_pendientes (estado='deferred') sin perder la tarea.
    let pre_snapshot = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;
    cfg.execute_reports = true;
    let completed = ReportExecutor::process_pending_reports_incremental(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
    )
    .await
    .unwrap();
    assert_eq!(
        completed, 0,
        "Lote con excepciones pendientes pasa a 'deferred' hasta resolución"
    );
    let inc_snapshot = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;
    assert_eq!(
        inc_snapshot[&14].nuevo_gestor.as_deref(),
        Some("Carlos Vega"),
        "Debe aplicar cambios válidos incluso cuando existan otras excepciones"
    );
    assert_eq!(
        inc_snapshot[&10].nuevo_gestor.as_deref(),
        Some("Maria Gomez")
    );

    let queue_row = sqlx::query(&format!(
        "SELECT estado, CAST(metadatos_alcance AS CHAR) AS meta FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(sync_sum.run_id.to_string())
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(queue_row.get::<String, _>("estado"), "deferred");
    let meta: serde_json::Value =
        serde_json::from_str(&queue_row.get::<String, _>("meta")).unwrap();
    assert_eq!(meta["estado_revision"], "pendiente_revision");
    assert_eq!(meta["actualizados"], 1);
    assert_eq!(meta["excepciones_count"], 5);
    assert_eq!(meta["excepciones"].as_array().unwrap().len(), 5);

    // 3. Restaurar y verificar equivalencia estricta contra sp_refresh_nuevo_gestor normalizado
    for row in pre_snapshot.values() {
        sqlx::query(&format!(
            "UPDATE `{}`.asignaciones SET NUEVO_GESTOR = ? WHERE ID = ?",
            cfg.reports_db
        ))
        .bind(&row.nuevo_gestor)
        .bind(row.id)
        .execute(&pools.target)
        .await
        .unwrap();
    }
    let full_row = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor(?, 1)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert!(!full_row.is_empty());
    let full_snapshot = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;
    assert_eq!(inc_snapshot, full_snapshot);
}

#[tokio::test]
async fn report_03_shared_lock_recovery_idempotency_and_no_full_cartera_scan() {
    let (mut cfg, pools) = reset_reports_lab().await;
    cfg.execute_reports = false;

    // 1. Poblar cartera de fondo (2,000 filas sin cambios + 1 cliente afectado)
    sqlx::query("INSERT INTO users (id,name,email,role,password) VALUES (1,'Gestor Inicial','gi@t.test','asesor','pw'),(2,'Gestor Nuevo','gn@t.test','asesor','pw')")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO clientes_cuentas (id,numdoc,operacion,entidad,cosecha) VALUES (1,'DOC-TARGET','OP-TGT','BCP','2026-01')")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado) VALUES (1,1,'DOC-TARGET','OP-TGT',1,'Gestor Inicial','2026-12-01 08:00:00','aprobada')")
        .execute(&pools.source).await.unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    sqlx::query(&format!(
        "DELETE FROM `{}`.crm_sync_reportes_pendientes",
        cfg.control_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    let active_period = cfg.periodo_activo;
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES (1,?,'DOC-TARGET','BCP','2026-01','Gestor Inicial','Gestor Inicial',1,100.00,10.00)",
        cfg.reports_db
    ))
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();
    for base in (2..2002usize).step_by(500) {
        let count = (2002 - base).min(500);
        let vals: Vec<String> = (0..count)
            .map(|i| {
                let id = base + i;
                format!("({id},{active_period},'BG-{id:06}','BCP','2026-01','Gestor Inicial','Gestor Inicial',1,50.00,5.00)")
            })
            .collect();
        sqlx::query(&format!(
            "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES {}",
            cfg.reports_db,
            vals.join(",")
        ))
        .execute(&pools.target)
        .await
        .unwrap();
    }

    // Cambio en 1 cliente
    sqlx::query("UPDATE asignar_clientes SET asesor_destino_user_id = 2, name = 'Gestor Nuevo', fecha_solicitud = '2026-12-01 09:00:00' WHERE id = 1")
        .execute(&pools.source).await.unwrap();
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    // 2. Bloqueo compartido kp_reportes_asignaciones_carga: contención debe fallar cerrado
    let mut lock_conn = pools.target.acquire().await.unwrap();
    let got: i32 = sqlx::query("SELECT GET_LOCK('kp_reportes_asignaciones_carga', 0)")
        .fetch_one(&mut *lock_conn)
        .await
        .unwrap()
        .get(0);
    assert_eq!(got, 1);

    let lock_err = ReportExecutor::process_pending_reports_incremental(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        lock_err.contains("Existe otro proceso activo"),
        "{lock_err}"
    );

    let _: i32 = sqlx::query("SELECT RELEASE_LOCK('kp_reportes_asignaciones_carga')")
        .fetch_one(&mut *lock_conn)
        .await
        .unwrap()
        .get(0);
    drop(lock_conn);

    // 3. Simular tarea huérfana 'in_progress' tras caída del proceso (> 15 min) y validar recuperación
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET estado = 'in_progress', intentos = 1, updated_at_utc = DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 20 MINUTE)",
        cfg.control_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Ejecutar con cuenta acotada kp_sync_reports_v16 y verificar bajo Handler_read_rnd_next (sin full cartera scan)
    let reports_pool = MySqlPool::connect(&format!(
        "mysql://kp_sync_reports_v16:reports_v16_secret_pass@127.0.0.1:23306/{}",
        cfg.reports_db
    ))
    .await
    .unwrap();
    let mut sess = reports_pool.acquire().await.unwrap();
    let rnd_before: u64 = sqlx::query("SHOW SESSION STATUS LIKE 'Handler_read_rnd_next'")
        .fetch_one(&mut *sess)
        .await
        .unwrap()
        .try_get::<String, _>(1)
        .unwrap()
        .parse()
        .unwrap();

    let run_id_row: String = sqlx::query(&format!(
        "SELECT run_id FROM `{}`.crm_sync_reportes_pendientes LIMIT 1",
        cfg.control_db
    ))
    .fetch_one(&mut *sess)
    .await
    .unwrap()
    .get(0);
    let groups = IncrementalReportResolver::resolve_affected_groups_for_runs(
        &reports_pool,
        &cfg.control_db,
        &cfg.target_schema,
        std::slice::from_ref(&run_id_row),
    )
    .await
    .unwrap();
    assert_eq!(groups.len(), 1);
    let groups_json = serde_json::to_string(&groups).unwrap();
    sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor_incremental(?, 1, '11111111-1111-1111-1111-111111111111', ?)",
        cfg.reports_db
    ))
    .bind(active_period)
    .bind(&groups_json)
    .fetch_one(&mut *sess)
    .await
    .unwrap();
    let rnd_after: u64 = sqlx::query("SHOW SESSION STATUS LIKE 'Handler_read_rnd_next'")
        .fetch_one(&mut *sess)
        .await
        .unwrap()
        .try_get::<String, _>(1)
        .unwrap()
        .parse()
        .unwrap();
    let delta_rnd = rnd_after - rnd_before;
    assert!(
        delta_rnd < 200,
        "La ruta incremental no debe ejecutar full scan sobre las 2,000+ filas de cartera (Handler_read_rnd_next delta={delta_rnd})"
    );
    drop(sess);

    // 4. Idempotencia ante reintento / recuperación post-COMMIT: procesar cola huérfana tras ya aplicado no duplica log
    let completed = ReportExecutor::process_pending_reports_incremental(
        &reports_pool,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
    )
    .await
    .unwrap();
    assert_eq!(completed, 1);

    let log_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_log_gestores WHERE reporte_id = 1",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(
        log_cnt, 1,
        "Idempotencia: no debe duplicar logs en asignaciones_log_gestores"
    );
}

#[tokio::test]
async fn report_04_dry_run_preserves_queue_and_stale_tasks() {
    let (mut cfg, pools) = reset_reports_lab().await;
    cfg.execute_reports = false;

    sqlx::query("INSERT INTO users (id,name,email,role,password) VALUES (1,'Gestor Inicial','gi@t.test','asesor','pw'),(2,'Gestor Nuevo','gn@t.test','asesor','pw')")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO clientes_cuentas (id,numdoc,operacion,entidad,cosecha) VALUES (1,'DOC-DRY','OP-DRY','BCP','2026-01')")
        .execute(&pools.source).await.unwrap();
    sqlx::query("INSERT INTO asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado) VALUES (1,1,'DOC-DRY','OP-DRY',1,'Gestor Inicial','2026-12-01 08:00:00','aprobada')")
        .execute(&pools.source).await.unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    sqlx::query(&format!(
        "DELETE FROM `{}`.crm_sync_reportes_pendientes",
        cfg.control_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    let active_period = cfg.periodo_activo;
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES (1,?,'DOC-DRY','BCP','2026-01','Gestor Inicial','Gestor Inicial',1,100.00,10.00)",
        cfg.reports_db
    ))
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    // Cambio en origen para generar tarea pendiente legítima
    sqlx::query("UPDATE asignar_clientes SET asesor_destino_user_id = 2, name = 'Gestor Nuevo', fecha_solicitud = '2026-12-01 09:00:00' WHERE id = 1")
        .execute(&pools.source).await.unwrap();
    let sync_res = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    let valid_run_id = sync_res.run_id.to_string();

    // Insertar tarea huérfana 'in_progress' (> 15 min), tarea 'failed' previa y tarea con periodo no autorizado
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_reportes_pendientes (run_id, reporte_codigo, periodo, estado, intentos, ultimo_error, created_at_utc, updated_at_utc) VALUES \
         ('stale-run-01', 'sp_refresh_nuevo_gestor', ?, 'in_progress', 1, NULL, DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 25 MINUTE), DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 20 MINUTE)), \
         (?, 'sp_refresh_nuevo_gestor', ?, 'failed', 2, 'error previo', UTC_TIMESTAMP(6), UTC_TIMESTAMP(6)), \
         ('unauth-period-01', 'sp_refresh_nuevo_gestor', 209901, 'pending', 0, NULL, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
        cfg.control_db
    ))
    .bind(active_period)
    .bind(&valid_run_id)
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    // Ejecutar process_pending_reports_incremental en modo dry-run (apply = false)
    let simulated = ReportExecutor::process_pending_reports_incremental(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        simulated, 2,
        "Debe simular las 2 tareas habilitadas del periodo activo"
    );

    // Ejecutar también el binario CLI `reports --dry-run` sin periodo fijo (usa America/Lima automático)
    let bin = env!("CARGO_BIN_EXE_kp-crm-sync");
    let out = std::process::Command::new(bin)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("KP_SYNC_PROTOCOL", "v3")
        .env("KP_SYNC_ENVIRONMENT", "local")
        .env("KP_SYNC_ALLOW_APPLY", "false")
        .env("KP_SYNC_EXECUTE_REPORTS", "false")
        .env("KP_SYNC_SOURCE_URL", &cfg.source_url)
        .env("KP_SYNC_TARGET_URL", &cfg.target_url)
        .env("KP_SYNC_TARGET_SCHEMA", &cfg.target_schema)
        .env("KP_SYNC_CONTROL_DB", &cfg.control_db)
        .env("KP_SYNC_REPORTS_DB", &cfg.reports_db)
        .env("KP_SYNC_AUTHORIZED_SOURCE_DBS", "kp_crm_cdc16_testing")
        .args(["reports", "--dry-run"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "CLI reports --dry-run debe completar sin errores: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Verificar que la cola quedó 100% intacta (no recuperó huérfana ni cambió estados/intentos)
    let stale_row = sqlx::query(&format!(
        "SELECT estado, intentos, ultimo_error FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = 'stale-run-01'",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(stale_row.get::<String, _>("estado"), "in_progress");
    assert_eq!(stale_row.get::<u32, _>("intentos"), 1);
    assert!(stale_row.get::<Option<String>, _>("ultimo_error").is_none());

    let pending_row = sqlx::query(&format!(
        "SELECT estado, intentos, completed_at_utc FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ? AND estado = 'pending'",
        cfg.control_db
    ))
    .bind(&valid_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(pending_row.get::<u32, _>("intentos"), 0);
    assert!(pending_row
        .get::<Option<chrono::NaiveDateTime>, _>("completed_at_utc")
        .is_none());

    let failed_row = sqlx::query(&format!(
        "SELECT estado, intentos, ultimo_error FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ? AND intentos = 2",
        cfg.control_db
    ))
    .bind(&valid_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(failed_row.get::<String, _>("estado"), "failed");
    assert_eq!(
        failed_row
            .get::<Option<String>, _>("ultimo_error")
            .as_deref(),
        Some("error previo")
    );

    let unauth_estado: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = 'unauth-period-01'",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(unauth_estado, "pending");

    // Verificar que asignaciones ni log fueron tocados
    let gestor_actual: String = sqlx::query(&format!(
        "SELECT NUEVO_GESTOR FROM `{}`.asignaciones WHERE ID = 1",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(gestor_actual, "Gestor Inicial");

    let log_cnt: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_log_gestores",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(log_cnt, 0);
}

#[tokio::test]
async fn report_05_invalid_audit_scope_stops_batch_without_completing() {
    let (cfg, pools) = reset_reports_lab().await;

    let active_period = cfg.periodo_activo;
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES (1,?,'DOC-BAD','BCP','2026-01','Gestor Inicial','Gestor Inicial',1,100.00,10.00)",
        cfg.reports_db
    ))
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    // Caso 1: alcance_anterior con JSON escalar no-objeto (antes era silenciado por .ok().flatten() o ignorado)
    let corrupt_run = "corrupt-scope-run-01";
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_cambios (run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc) \
         VALUES (?, 'clientes_cuentas', '999', 'UPDATE', JSON_QUOTE('corrupt-string'), NULL, UTC_TIMESTAMP(6))",
        cfg.control_db
    ))
    .bind(corrupt_run)
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_reportes_pendientes (run_id, reporte_codigo, periodo, estado, intentos, created_at_utc, updated_at_utc) \
         VALUES (?, 'sp_refresh_nuevo_gestor', ?, 'pending', 0, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
        cfg.control_db
    ))
    .bind(corrupt_run)
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    let err = ReportExecutor::process_pending_reports_incremental(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("Datos inválidos en auditoría de cambios"),
        "Error inesperado: {err}"
    );

    let queue_row = sqlx::query(&format!(
        "SELECT estado, intentos, ultimo_error, completed_at_utc FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(corrupt_run)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(queue_row.get::<String, _>("estado"), "failed");
    assert_eq!(queue_row.get::<u32, _>("intentos"), 1);
    assert!(queue_row
        .get::<Option<String>, _>("ultimo_error")
        .as_deref()
        .unwrap_or_default()
        .contains("alcance_anterior"));
    assert!(queue_row
        .get::<Option<chrono::NaiveDateTime>, _>("completed_at_utc")
        .is_none());

    // Caso 2: tabla temporal/alternativa con alcance_nuevo texto malformado para probar decodificación directa JSON fallida
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET estado = 'completed' WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(corrupt_run)
    .execute(&pools.target)
    .await
    .unwrap();

    let missing_scope_run = "missing-scope-run-02";
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_cambios (run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc) \
         VALUES (?, 'asignar_clientes', '500', 'INSERT', NULL, NULL, UTC_TIMESTAMP(6))",
        cfg.control_db
    ))
    .bind(missing_scope_run)
    .execute(&pools.target)
    .await
    .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_reportes_pendientes (run_id, reporte_codigo, periodo, estado, intentos, created_at_utc, updated_at_utc) \
         VALUES (?, 'sp_refresh_nuevo_gestor', ?, 'pending', 0, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
        cfg.control_db
    ))
    .bind(missing_scope_run)
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    let err2 = ReportExecutor::process_pending_reports_incremental(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err2.contains("INSERT sin alcance_nuevo válido"),
        "Error inesperado: {err2}"
    );
    let estado2: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(missing_scope_run)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(estado2, "failed");
}

#[tokio::test]
async fn report_06_pilot_v16_cli_guards_and_vps_grants() {
    let bin = env!("CARGO_BIN_EXE_kp-crm-sync");
    let source_pilot =
        "mysql://kp_sync_source:source_secret_pass@127.0.0.1:13306/u480021566_prueba";
    let target_pilot =
        "mysql://kp_sync_target:target_secret_pass@127.0.0.1:23306/kp_crm_replica_v16_test";

    let run_cli = |args: &[&str], extra_envs: &[(&str, &str)]| {
        let mut cmd = std::process::Command::new(bin);
        cmd.env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("KP_SYNC_PROTOCOL", "v3")
            .env("KP_SYNC_ENVIRONMENT", "pilot_v16")
            .env("KP_SYNC_SOURCE_URL", source_pilot)
            .env("KP_SYNC_TARGET_URL", target_pilot)
            .env("KP_SYNC_TARGET_SCHEMA", "kp_crm_replica_v16_test")
            .env("KP_SYNC_CONTROL_DB", "kp_control_v16_test")
            .env("KP_SYNC_REPORTS_DB", "kp_reportes_v16_test")
            .env("KP_SYNC_AUTHORIZED_SOURCE_DBS", "u480021566_prueba");
        for (k, v) in extra_envs {
            cmd.env(k, v);
        }
        cmd.args(args).output().unwrap()
    };

    // 1. Reportes automáticos/aplicación deshabilitados por defecto (KP_SYNC_EXECUTE_REPORTS omitido -> false)
    let out_default = run_cli(&["reports", "--apply"], &[("KP_SYNC_ALLOW_APPLY", "true")]);
    assert!(
        !out_default.status.success(),
        "Sin KP_SYNC_EXECUTE_REPORTS=true debe rechazar reports --apply"
    );
    let combined_default = format!(
        "{}{}",
        String::from_utf8_lossy(&out_default.stdout),
        String::from_utf8_lossy(&out_default.stderr)
    );
    assert!(
        combined_default.contains("KP_SYNC_EXECUTE_REPORTS"),
        "output={combined_default}"
    );

    // 2. Esquema de reportes no autorizado en pilot_v16 (ej. kp_reportes productivo) -> rechazado en --apply y --dry-run
    for mode_arg in ["--apply", "--dry-run"] {
        let out_bad_rep = run_cli(
            &["reports", mode_arg],
            &[
                ("KP_SYNC_ALLOW_APPLY", "true"),
                ("KP_SYNC_EXECUTE_REPORTS", "true"),
                ("KP_SYNC_REPORTS_DB", "kp_reportes"),
            ],
        );
        assert!(
            !out_bad_rep.status.success(),
            "Debe rechazar kp_reportes en pilot_v16 ({mode_arg})"
        );
        let combined_rep = format!(
            "{}{}",
            String::from_utf8_lossy(&out_bad_rep.stdout),
            String::from_utf8_lossy(&out_bad_rep.stderr)
        );
        assert!(
            combined_rep.contains("kp_reportes_v16_test"),
            "output={combined_rep}"
        );
    }

    // 3. Origen/réplica/control no autorizados en pilot_v16 -> rechazado
    let out_bad_src = run_cli(
        &["reports", "--apply"],
        &[
            ("KP_SYNC_ALLOW_APPLY", "true"),
            ("KP_SYNC_EXECUTE_REPORTS", "true"),
            (
                "KP_SYNC_SOURCE_URL",
                "mysql://kp_sync_source:source_secret_pass@127.0.0.1:13306/u480021566_kpinvest_bd",
            ),
        ],
    );
    assert!(!out_bad_src.status.success());
    let combined_src = format!(
        "{}{}",
        String::from_utf8_lossy(&out_bad_src.stdout),
        String::from_utf8_lossy(&out_bad_src.stderr)
    );
    assert!(
        combined_src.contains("u480021566_prueba"),
        "output={combined_src}"
    );

    // 4. Con los 4 esquemas piloto autorizados exactos y flags explícitos -> permitido (periodo automático America/Lima)
    let (_cfg, pools) = reset_reports_lab().await;
    drop(pools);
    let out_ok = run_cli(
        &["reports", "--apply"],
        &[
            ("KP_SYNC_ALLOW_APPLY", "true"),
            ("KP_SYNC_EXECUTE_REPORTS", "true"),
        ],
    );
    assert!(
        out_ok.status.success(),
        "Con los 4 esquemas pilot_v16 exactos reports --apply debe estar permitido: stderr={}",
        String::from_utf8_lossy(&out_ok.stderr)
    );

    // 5. Verificar que sql/reports_v16/05_vps_reports_grants.sql cumple permisos mínimos VPS sin fechas fijas
    let vps_sql = std::fs::read_to_string("sql/reports_v16/05_vps_reports_grants.sql").unwrap();
    let vps_statements: String = vps_sql
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!vps_statements.contains("@'%'"), "No debe contener @'%'");
    assert!(
        !vps_statements.contains("202612"),
        "No debe contener año/mes fijo"
    );
    assert!(
        vps_statements.contains("sp_refresh_nuevo_gestor_incremental"),
        "Debe otorgar EXECUTE sobre sp_refresh_nuevo_gestor_incremental"
    );
    assert!(
        !vps_sql.contains("secret_pass") && vps_sql.contains("<PASSWORD_REPORTES_V16_SEGURO>"),
        "No debe incluir contraseñas fijas"
    );
    assert!(vps_statements.contains("@'127.0.0.1'") && vps_statements.contains("@'localhost'"));
    for prod_schema in [
        "`kp_crm_replica`",
        "`kp_control`",
        "`kp_reportes`",
        "`kp_crm_replica_v3_test`",
        "`kp_control_v3_test`",
    ] {
        assert!(
            !vps_statements.contains(&format!("ON {prod_schema}.")),
            "No debe otorgar privilegios sobre {prod_schema}"
        );
    }
}

#[tokio::test]
async fn report_07_transition_dec_2026_to_jan_2027_and_unpublished_queue_preservation() {
    let (mut cfg, pools) = reset_reports_lab().await;
    cfg.execute_reports = false;

    // Pool dedicado de 1 sola conexión para controlar determinísticamente @kp_reports_override_periodo_actual en SQL
    let single_pool = MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&cfg.target_url)
        .await
        .unwrap();

    sqlx::query("DROP TABLE IF EXISTS `kp_reportes_v16_test`.`asignaciones_excluidas_202701`")
        .execute(&single_pool)
        .await
        .unwrap();
    ensure_excluidas_table(&single_pool, &cfg.reports_db, 202612).await;
    sqlx::query("DELETE FROM `kp_reportes_v16_test`.`asignaciones_excluidas_202612`")
        .execute(&single_pool)
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO users (id,name,email,role,password) VALUES \
         (1,'Asesor Dic','ad@t.test','asesor','pw'), \
         (2,'Asesor Ene','ae@t.test','asesor','pw'), \
         (3,'Cancelados','can@t.test','asesor','pw')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO clientes_cuentas (id,numdoc,operacion,entidad,cosecha) VALUES \
         (1,'DOC-TRAN','OP-T1','BCP','2026-01'), \
         (2,'DOC-EXC-2027','OP-T2','BCP','2027-01')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO asignar_clientes (id,cliente_cuenta_id,numdoc,operacion,asesor_destino_user_id,name,fecha_solicitud,estado) VALUES \
         (1,1,'DOC-TRAN','OP-T1',1,'Asesor Dic','2026-12-31 18:00:00','aprobada'), \
         (2,2,'DOC-EXC-2027','OP-T2',3,'Cancelados','2026-12-31 18:00:00','aprobada')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    sqlx::query(&format!(
        "DELETE FROM `{}`.crm_sync_reportes_pendientes",
        cfg.control_db
    ))
    .execute(&single_pool)
    .await
    .unwrap();

    // 1. Fin de diciembre 2026 (202612 activo, 202611 histórico)
    sqlx::query("SET @kp_reports_override_periodo_actual = 202612")
        .execute(&single_pool)
        .await
        .unwrap();
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES \
         (100,202611,'DOC-TRAN','BCP','2026-01','HIST_NOV','HIST_NOV',1,100.00,10.00), \
         (101,202612,'DOC-TRAN','BCP','2026-01','HIST_DIC','Asesor Inicial',1,200.00,20.00)",
        cfg.reports_db
    ))
    .execute(&single_pool)
    .await
    .unwrap();

    sqlx::query("UPDATE asignar_clientes SET asesor_destino_user_id = 2, name = 'Asesor Ene', fecha_solicitud = '2026-12-31 23:55:00' WHERE id = 1")
        .execute(&pools.source)
        .await
        .unwrap();
    let sync_dec = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET periodo = 202612 WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(sync_dec.run_id.to_string())
    .execute(&single_pool)
    .await
    .unwrap();

    let processed_dec = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &single_pool,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &[202612],
        true,
        true,
        202612,
    )
    .await
    .unwrap();
    assert_eq!(processed_dec, 1);

    let snap_dec = snapshot_asignaciones(&single_pool, &cfg.reports_db).await;
    assert_eq!(snap_dec[&101].nuevo_gestor.as_deref(), Some("Asesor Ene"));
    assert_eq!(snap_dec[&100].nuevo_gestor.as_deref(), Some("HIST_NOV"));

    // Bloqueo explícito de periodo histórico 202611
    let hist_err = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor_incremental(202611, 1, 'hist-check', '[]')",
        cfg.reports_db
    ))
    .fetch_all(&single_pool)
    .await
    .unwrap_err()
    .to_string();
    assert!(
        hist_err.contains("Periodo historico bloqueado"),
        "{hist_err}"
    );

    // 2. Cambio a enero 2027 (202701) ANTES de publicar 202701 ni asignaciones_excluidas_202701
    sqlx::query("SET @kp_reports_override_periodo_actual = 202701")
        .execute(&single_pool)
        .await
        .unwrap();

    // Cambio en origen mientras 202701 aún no existe en asignaciones
    sqlx::query("UPDATE asignar_clientes SET asesor_destino_user_id = 1, name = 'Asesor Dic', fecha_solicitud = '2027-01-01 00:02:00' WHERE id = 1")
        .execute(&pools.source)
        .await
        .unwrap();
    let sync_jan_unpub = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    let run_jan = sync_jan_unpub.run_id.to_string();
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET periodo = 202701 WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&run_jan)
    .execute(&single_pool)
    .await
    .unwrap();
    // Agregar también tarea remanente de 202612 para comprobar que no se altera nada mientras 202701 no esté publicado
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_reportes_pendientes (run_id, reporte_codigo, periodo, estado, intentos, created_at_utc, updated_at_utc) \
         VALUES (?, 'sp_refresh_nuevo_gestor', 202612, 'pending', 0, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))",
        cfg.control_db
    ))
    .bind(sync_dec.run_id.to_string())
    .execute(&single_pool)
    .await
    .unwrap();

    let res_unpub = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &single_pool,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &[202701],
        true,
        true,
        202701,
    )
    .await
    .unwrap();
    assert_eq!(res_unpub, 0);

    // Cola preservada íntegra y otros periodos intactos
    let pending_unpub = sqlx::query(&format!(
        "SELECT periodo, estado, intentos FROM `{}`.crm_sync_reportes_pendientes WHERE estado <> 'completed' ORDER BY periodo ASC",
        cfg.control_db
    ))
    .fetch_all(&single_pool)
    .await
    .unwrap();
    assert_eq!(pending_unpub.len(), 2);
    for r in &pending_unpub {
        assert_eq!(r.get::<String, _>("estado"), "pending");
        assert_eq!(r.get::<u32, _>("intentos"), 0);
    }
    let snap_still_dec = snapshot_asignaciones(&single_pool, &cfg.reports_db).await;
    assert_eq!(
        snap_still_dec[&101].nuevo_gestor.as_deref(),
        Some("Asesor Ene"),
        "No debe tocar diciembre 2026 mientras enero 2027 no esté publicado"
    );

    // 3. Publicar enero 2027 (asignaciones PERIODO=202701 + tabla dinámica asignaciones_excluidas_202701)
    ensure_excluidas_table(&single_pool, &cfg.reports_db, 202701).await;
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES \
         (201,202701,'DOC-TRAN','BCP','2026-01','HIST_ENE','Asesor Ene',1,300.00,30.00), \
         (202,202701,'DOC-EXC-2027','BCP','2027-01','Inicial 2027','Inicial 2027',1,400.00,40.00)",
        cfg.reports_db
    ))
    .execute(&single_pool)
    .await
    .unwrap();
    // También registrar exclusión previa en 202701 y nueva excepción 'EXCLUIR' en DOC-EXC-2027 dentro del mismo lote
    sqlx::query(&format!(
        "INSERT INTO `{}`.crm_sync_cambios (run_id, tabla, fila_id, accion, alcance_anterior, alcance_nuevo, fecha_utc) \
         VALUES (?, 'asignar_clientes', '2', 'INSERT', NULL, JSON_OBJECT('id',2,'cliente_cuenta_id',2,'numdoc','DOC-EXC-2027','operacion','OP-T2','estado','aprobada'), UTC_TIMESTAMP(6))",
        cfg.control_db
    ))
    .bind(&run_jan)
    .execute(&single_pool)
    .await
    .unwrap();

    // Ejecutar 6 ciclos de 5 minutos con excepción activa:
    // - 202612 queda bloqueado por histórico (sin tocar ID=101 en asignaciones)
    // - ID=201 en 202701 se actualiza válidamente a 'Asesor Dic'
    // - ID=202 genera excepción 'EXCLUIR', quedando la tarea en 'deferred' durante >5 reintentos sin perderse
    for iter in 1..=6u32 {
        let completed = ReportExecutor::process_pending_reports_incremental_with_active_period(
            &single_pool,
            &cfg.target_schema,
            &cfg.control_db,
            &cfg.reports_db,
            &[202701],
            true,
            true,
            202701,
        )
        .await
        .unwrap();
        assert_eq!(completed, 0, "iter {iter}");
    }

    let snap_jan = snapshot_asignaciones(&single_pool, &cfg.reports_db).await;
    assert_eq!(snap_jan[&101].nuevo_gestor.as_deref(), Some("Asesor Ene"));
    assert_eq!(snap_jan[&201].nuevo_gestor.as_deref(), Some("Asesor Dic"));
    assert_eq!(snap_jan[&202].nuevo_gestor.as_deref(), Some("Inicial 2027"));

    let dec_hist_estado: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.crm_sync_reportes_pendientes WHERE periodo = 202612 AND run_id = ? ORDER BY id DESC LIMIT 1",
        cfg.control_db
    ))
    .bind(sync_dec.run_id.to_string())
    .fetch_one(&single_pool)
    .await
    .unwrap()
    .get(0);
    assert_eq!(dec_hist_estado, "period_not_enabled");

    let jan_deferred = sqlx::query(&format!(
        "SELECT estado, intentos, CAST(metadatos_alcance AS CHAR) AS meta FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&run_jan)
    .fetch_one(&single_pool)
    .await
    .unwrap();
    assert_eq!(jan_deferred.get::<String, _>("estado"), "deferred");
    assert_eq!(jan_deferred.get::<u32, _>("intentos"), 6);
    assert!(jan_deferred.get::<String, _>("meta").contains("EXCLUIR"));

    // 4. Resolver excepción en CRM (DOC-EXC-2027 -> Asesor Dic), sincronizar y reintentar: tarea deferred pasa a completed
    sqlx::query("UPDATE asignar_clientes SET asesor_destino_user_id = 1, name = 'Asesor Dic', fecha_solicitud = '2027-01-01 00:35:00' WHERE id = 2")
        .execute(&pools.source)
        .await
        .unwrap();
    let sync_resolve = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET periodo = 202701 WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(sync_resolve.run_id.to_string())
    .execute(&single_pool)
    .await
    .unwrap();

    let completed_final = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &single_pool,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &[202701],
        true,
        true,
        202701,
    )
    .await
    .unwrap();
    assert_eq!(completed_final, 2);

    let snap_final = snapshot_asignaciones(&single_pool, &cfg.reports_db).await;
    assert_eq!(snap_final[&202].nuevo_gestor.as_deref(), Some("Asesor Dic"));

    let estado_jan_final: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&run_jan)
    .fetch_one(&single_pool)
    .await
    .unwrap()
    .get(0);
    assert_eq!(estado_jan_final, "completed");

    // Verificar rechazo de modificación histórica sobre 202612 cuando activo es 202701
    let hist_202612_err = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor_incremental(202612, 1, 'hist-202612', '[]')",
        cfg.reports_db
    ))
    .fetch_all(&single_pool)
    .await
    .unwrap_err()
    .to_string();
    assert!(
        hist_202612_err.contains("Periodo historico bloqueado"),
        "{hist_202612_err}"
    );

    sqlx::query("SET @kp_reports_override_periodo_actual = NULL")
        .execute(&single_pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE IF EXISTS `kp_reportes_v16_test`.`asignaciones_excluidas_202701`")
        .execute(&single_pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn report_08_asignaciones_v2_generator_metas_pagos_views_and_dec_to_jan() {
    use kp_crm_sync::reports::AsignacionesV2Generator;
    use rust_decimal::Decimal;
    use std::str::FromStr;

    let (cfg, pools) = reset_reports_lab().await;

    // Limpiar tablas auxiliares V2
    for t in [
        "asignaciones_cuentas_apertura",
        "asignaciones_pagos_historicos",
        "asignaciones_metas",
        "asignaciones_metas_objetivos",
        "asignaciones_catalogo_mc",
    ] {
        sqlx::query(&format!("DELETE FROM `{}`.`{t}`", cfg.reports_db))
            .execute(&pools.target)
            .await
            .unwrap();
    }

    // Sembrar catálogo MC (5 categorías)
    for (sit, mc) in [
        ("CONTACTO DIRECTO POSITIVO", "CD+"),
        ("CONTACTO DIRECTO NEGATIVO", "CD-"),
        ("CONTACTO INDIRECTO", "CI"),
        ("NO CONTACTO", "NC"),
        ("SIN GESTION", "SG"),
    ] {
        sqlx::query(&format!(
            "INSERT INTO `{}`.asignaciones_catalogo_mc (situacion, mc, activo) VALUES (?, ?, 1)",
            cfg.reports_db
        ))
        .bind(sit)
        .bind(mc)
        .execute(&pools.target)
        .await
        .unwrap();
    }

    // Sembrar réplica de clientes_cuentas (incluyendo ceros iniciales y múltiples operaciones por documento)
    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, deuda_capital, deuda_total) VALUES \
         (1, '00123456', '000001', 'ENT_A', 'COS_01', 1000.00, 1200.00), \
         (2, '00123456', '000002', 'ENT_A', 'COS_01', 500.00, 600.00), \
         (3, '00999999', '000003', 'ENT_A', 'COS_01', 1500.00, 1800.00), \
         (4, '00555555', '000004', 'ENT_A', 'COS_ESCALL', 2000.00, 2200.00), \
         (5, '00666666', '000005', 'ENT_A', 'COS_BKC', 1000.00, 1100.00), \
         (6, '00777777', '000006', 'ENT_A', 'COS_01', 400.00, 450.00)",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Sembrar pagos desde 2019 hasta 202612 (sin duplicar cuando el cliente tiene 2 operaciones)
    sqlx::query(&format!(
        "INSERT INTO `{}`.pagos (id, numdoc, operacion, entidad, cosecha, monto_pagado, fecha) VALUES \
         (1, '00123456', '000001', 'ENT_A', 'COS_01', 100.00, '2019-06-15'), \
         (2, '00123456', '000002', 'ENT_A', 'COS_01', 250.50, '2026-10-10'), \
         (3, '00123456', '000001', 'ENT_A', 'COS_01', 150.00, '2026-12-05'), \
         (4, '00999999', '000003', 'ENT_A', 'COS_01', 50.00, '2026-11-20')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Sembrar periodo histórico 202611 (intocable) y filas de 202612 con SITUACION preservada
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID, PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, FLG_CUENTAS, DEUDA_CAPITAL, ACUM_PAGO, CANAL, SITUACION) VALUES \
         (100, 202611, '00123456', 'ENT_A', 'COS_01', 'HIST_NOV', 'HIST_NOV', 2, 1500.00, 100.00, 'ASESOR', 'SIN GESTION'), \
         (201, 202612, '00123456', 'ENT_A', 'COS_01', 'Asesor Uno', 'Asesor Uno', 2, 1500.00, 0.00, 'ASESOR', 'CONTACTO DIRECTO POSITIVO'), \
         (202, 202612, '00999999', 'ENT_A', 'COS_01', 'Asesor Uno', 'Asesor Uno', 1, 1500.00, 0.00, 'ASESOR', 'CONTACTO INDIRECTO'), \
         (203, 202612, '00555555', 'ENT_A', 'COS_ESCALL', 'ESCALL', 'ESCALL', 1, 2000.00, 0.00, 'EMPRESA', 'NO CONTACTO'), \
         (204, 202612, '00666666', 'ENT_A', 'COS_BKC', 'BKC', 'BKC', 1, 1000.00, 0.00, 'EMPRESA', NULL), \
         (205, 202612, '00777777', 'ENT_A', 'COS_01', 'BOLSA GENERAL', 'BOLSA GENERAL', 1, 400.00, 0.00, 'ASESOR', 'SIN GESTION')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // Configurar meta de ESCALL (confirmado = 0 para advertencia sin reescalar); BKC queda pendiente
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones_metas_objetivos (periodo, canal, gestor, cosecha, meta_objetivo, activo, confirmado, observacion) VALUES \
         (202612, 'EMPRESA', 'ESCALL', 'COS_ESCALL', 5000.00, 1, 0, 'Pendiente confirmacion comercial')",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 1. Periodo histórico 202611 debe ser rechazado estrictamente
    let hist_err = AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202611,
        202612,
        false,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(hist_err.contains("Periodo histórico"), "{hist_err}");

    // 2. Dry-run no persiste cambios
    let dry = AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        true,
    )
    .await
    .unwrap();
    assert!(dry.dry_run);
    assert!(dry.pagos_conciliados);
    let ph_cnt_dry: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_pagos_historicos",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(ph_cnt_dry, 0);

    // 3. Apply persiste pagos normalizados, metas exactas, meta cero y clasificaciones
    let applied = AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();
    assert!(!applied.dry_run);
    assert!(applied.pagos_conciliados);
    assert_eq!(applied.registros_asignacion, 5);
    assert_eq!(applied.documentos_unicos, 5);
    assert_eq!(applied.cuentas_apertura, 6);
    assert_eq!(applied.registros_meta_cero, 1); // BOLSA GENERAL
    assert_eq!(applied.registros_situacion_pendiente, 1); // BKC (ID 204)
    assert_eq!(
        applied.pagos_acumulado_total,
        Decimal::from_str("550.50").unwrap(),
        "No deben duplicarse pagos cuando el cliente 00123456 tiene 2 operaciones"
    );
    // 38000.00 (Asesor Uno) + 5000.00 (ESCALL) = 43000.00 exactos
    assert_eq!(
        applied.suma_metas_asignadas,
        Decimal::from_str("43000.00").unwrap()
    );
    assert_eq!(applied.suma_metas_asignadas, applied.suma_objetivos_grupos);
    assert!(applied
        .diagnostics
        .iter()
        .any(|d| d.code == "META_PENDING_CONFIGURATION"));
    assert!(applied
        .diagnostics
        .iter()
        .any(|d| d.code == "META_UNCONFIRMED"));

    // 4. Verificar vistas productivas (especialmente SITUACION real != NULL en vw_data_operativa_kp)
    let op_row = sqlx::query(&format!(
        "SELECT DOCUMENTO, META, SEGMENTO, SUBSEGMENTO, SITUACION, MC, ACUM_PAGO, ACUM_PAGO_6M, ACUM_PAGO_PARCIAL, ESTADO_PAGO \
         FROM `{}`.vw_data_operativa_kp WHERE ID = 201",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    let doc_201: String = op_row.get("DOCUMENTO");
    let meta_201: Decimal = op_row.get("META");
    let seg_201: Option<String> = op_row.get("SEGMENTO");
    let subseg_201: Option<String> = op_row.get("SUBSEGMENTO");
    let sit_201: Option<String> = op_row.get("SITUACION");
    let mc_201: Option<String> = op_row.get("MC");
    let acum_201: Decimal = op_row.get("ACUM_PAGO");
    let acum_6m_201: Decimal = op_row.get("ACUM_PAGO_6M");
    let acum_parc_201: Decimal = op_row.get("ACUM_PAGO_PARCIAL");
    let estado_201: String = op_row.get("ESTADO_PAGO");
    assert_eq!(doc_201, "00123456");
    assert_eq!(meta_201, Decimal::from_str("19000.00").unwrap());
    assert!(seg_201.is_none());
    assert!(subseg_201.is_none());
    assert_eq!(sit_201.as_deref(), Some("CONTACTO DIRECTO POSITIVO"));
    assert_eq!(mc_201.as_deref(), Some("CD+"));
    assert_eq!(acum_201, Decimal::from_str("500.50").unwrap());
    assert_eq!(acum_6m_201, Decimal::from_str("250.50").unwrap());
    assert_eq!(acum_parc_201, Decimal::from_str("150.00").unwrap());
    assert_eq!(estado_201, "CON PAGO EN PERIODO");

    // Verificar BOLSA GENERAL tiene META = 0.00 (no NULL)
    let meta_bolsa: Decimal = sqlx::query(&format!(
        "SELECT META FROM `{}`.vw_asignaciones_actualizadas WHERE ID = 205",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(meta_bolsa, Decimal::from_str("0.00").unwrap());

    // Verificar vista de control multi-periodo
    let ctrl_cnt: i64 = sqlx::query(&format!(
        "SELECT TOTAL_REGISTROS FROM `{}`.vw_asignaciones_control_actualizacion WHERE PERIODO = 202612",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(ctrl_cnt, 5);

    // 5. Idempotencia en reejecución de 202612
    let rerun = AsignacionesV2Generator::run(
        &pools.target,
        &cfg.target_schema,
        &cfg.reports_db,
        202612,
        202612,
        false,
    )
    .await
    .unwrap();
    assert_eq!(rerun.suma_metas_asignadas, applied.suma_metas_asignadas);
    assert_eq!(rerun.pagos_acumulado_total, applied.pagos_acumulado_total);

    // 6. Cambio de diciembre 2026 a enero 2027 (202701)
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.asignaciones_excluidas_202701 LIKE `{}`.asignaciones_excluidas_202612",
        cfg.reports_db, cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 202612 ahora es histórico cuando activo es 202701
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
    assert!(jan.registros_asignacion >= 5);

    sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.asignaciones_excluidas_202701",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();
}
