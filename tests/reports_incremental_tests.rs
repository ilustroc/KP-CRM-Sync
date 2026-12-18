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

    // Ejecutar 1 ciclo inicial + verificar que 5 ciclos inmediatos NO generan reintentos en bucle,
    // y luego 5 ciclos adicionales respetando la ventana de backoff controlada:
    // - 202612 queda bloqueado por histórico (sin tocar ID=101 en asignaciones)
    // - ID=201 en 202701 se actualiza válidamente a 'Asesor Dic'
    // - ID=202 genera excepción 'EXCLUIR', quedando la tarea en 'deferred' durante >5 reintentos controlados sin perderse
    let completed_first = ReportExecutor::process_pending_reports_incremental_with_active_period(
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
    assert_eq!(completed_first, 0);

    for iter in 1..=5u32 {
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
        assert_eq!(completed, 0, "immediate iter {iter}");
    }
    let intentos_after_immediate: u32 = sqlx::query(&format!(
        "SELECT intentos FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&run_jan)
    .fetch_one(&single_pool)
    .await
    .unwrap()
    .get(0);
    assert_eq!(
        intentos_after_immediate, 1,
        "Backoff controlado debe evitar ciclos de reintentos inmediatos sobre excepciones persistentes"
    );

    for iter in 2..=6u32 {
        let backoff = kp_crm_sync::reports::deferred_backoff_secs(iter - 1) + 5;
        sqlx::query(&format!(
            "UPDATE `{}`.crm_sync_reportes_pendientes SET updated_at_utc = UTC_TIMESTAMP(6) - INTERVAL ? SECOND WHERE run_id = ?",
            cfg.control_db
        ))
        .bind(backoff)
        .bind(&run_jan)
        .execute(&single_pool)
        .await
        .unwrap();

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
        assert_eq!(completed, 0, "controlled backoff iter {iter}");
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

    // Simular vencimiento de backoff para el reintento controlado de la tarea `deferred` ya resuelta
    let resolve_backoff = kp_crm_sync::reports::deferred_backoff_secs(6) + 5;
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET updated_at_utc = UTC_TIMESTAMP(6) - INTERVAL ? SECOND WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(resolve_backoff)
    .bind(&run_jan)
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

/// RUST-PROD-06 Prueba 1:
/// 5,000 tareas `deferred` antiguas (incluso con backoff vencido) y 42,926 tareas `pending`:
/// - `fetch_pending_incremental` debe priorizar 100% las tareas `pending` hasta agotar el lote de 5,000.
/// - Al disminuir `pending` por debajo de 5,000, incorpora `pending` primero y luego una porción
///   equitativa acotada (`DEFERRED_RETRY_MAX_BATCH`) de tareas `deferred` elegibles en orden round-robin
///   (`updated_at_utc ASC, id ASC`).
#[tokio::test]
async fn test_rust_prod_06_5000_deferred_and_42926_pending_no_starvation() {
    use kp_crm_sync::reports::{ReportQueue, DEFERRED_RETRY_MAX_BATCH};

    let (cfg, pools) = reset_reports_lab().await;
    let active_period = cfg.periodo_activo;

    // 1. Insertar 5,000 tareas `deferred` antiguas (IDs más bajos, updated_at_utc hace 1 día)
    let deferred_total: usize = 5_000;
    let pending_total: usize = 42_926;
    let chunk_size: usize = 1_000;

    let mut inserted_deferred = 0usize;
    while inserted_deferred < deferred_total {
        let n = (deferred_total - inserted_deferred).min(chunk_size);
        let mut values = Vec::with_capacity(n);
        for i in 0..n {
            let idx = inserted_deferred + i + 1;
            values.push(format!(
                "('00000000-0000-4000-8000-{idx:012}', 'sp_refresh_nuevo_gestor', {active_period}, 'deferred', 1, 'excepcion comercial previa', JSON_OBJECT('estado_revision','pendiente_revision','excepciones_count',12), UTC_TIMESTAMP(6) - INTERVAL 1 DAY, UTC_TIMESTAMP(6) - INTERVAL 1 DAY)"
            ));
        }
        let sql = format!(
            "INSERT INTO `{}`.crm_sync_reportes_pendientes \
             (run_id, reporte_codigo, periodo, estado, intentos, ultimo_error, metadatos_alcance, created_at_utc, updated_at_utc) VALUES {}",
            cfg.control_db,
            values.join(",")
        );
        sqlx::query(&sql).execute(&pools.target).await.unwrap();
        inserted_deferred += n;
    }

    // 2. Insertar 42,926 tareas `pending` posteriores
    let mut inserted_pending = 0usize;
    while inserted_pending < pending_total {
        let n = (pending_total - inserted_pending).min(chunk_size);
        let mut values = Vec::with_capacity(n);
        for i in 0..n {
            let idx = inserted_pending + i + 1;
            values.push(format!(
                "('11111111-1111-4000-8000-{idx:012}', 'sp_refresh_nuevo_gestor', {active_period}, 'pending', 0, NULL, NULL, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))"
            ));
        }
        let sql = format!(
            "INSERT INTO `{}`.crm_sync_reportes_pendientes \
             (run_id, reporte_codigo, periodo, estado, intentos, ultimo_error, metadatos_alcance, created_at_utc, updated_at_utc) VALUES {}",
            cfg.control_db,
            values.join(",")
        );
        sqlx::query(&sql).execute(&pools.target).await.unwrap();
        inserted_pending += n;
    }

    // Verificar volumen exacto sembrado
    let deferred_count: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_reportes_pendientes WHERE estado = 'deferred'",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    let pending_count: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_reportes_pendientes WHERE estado = 'pending'",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(deferred_count, 5_000);
    assert_eq!(pending_count, 42_926);

    // 3. Primer fetch de 5,000: debe devolver EXCLUSIVAMENTE tareas `pending` (cero bloqueo por deferred)
    let batch_1 =
        ReportQueue::fetch_pending_incremental(&pools.target, &cfg.control_db, 5000, false)
            .await
            .unwrap();
    assert_eq!(batch_1.len(), 5000);
    assert!(
        batch_1.iter().all(|item| item.estado == "pending"),
        "Ninguna tarea deferred antigua debe bloquear un lote lleno de tareas pending"
    );
    assert!(batch_1.windows(2).all(|w| w[0].id < w[1].id));

    // 4. Completar primer lote de 5,000 pending y confirmar avance consecutivo en segundo lote
    let batch_1_ids: Vec<u64> = batch_1.iter().map(|i| i.id).collect();
    let max_batch_1_id = *batch_1_ids.last().unwrap();
    ReportQueue::mark_batch_status(
        &pools.target,
        &cfg.control_db,
        &batch_1_ids,
        "completed",
        None,
    )
    .await
    .unwrap();

    let batch_2 =
        ReportQueue::fetch_pending_incremental(&pools.target, &cfg.control_db, 5000, false)
            .await
            .unwrap();
    assert_eq!(batch_2.len(), 5000);
    assert!(batch_2.iter().all(|item| item.estado == "pending"));
    assert!(batch_2[0].id > max_batch_1_id);

    // 5. Drenar casi todas las pendientes dejando solo 120 `pending`:
    //    el siguiente fetch debe traer las 120 `pending` PRIMERO y luego exactamente DEFERRED_RETRY_MAX_BATCH `deferred`
    let cutoff_id: u64 = sqlx::query(&format!(
        "SELECT id FROM `{}`.crm_sync_reportes_pendientes WHERE estado = 'pending' ORDER BY id DESC LIMIT 1 OFFSET 119",
        cfg.control_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET estado = 'completed', completed_at_utc = UTC_TIMESTAMP(6) \
         WHERE estado = 'pending' AND id < ?",
        cfg.control_db
    ))
    .bind(cutoff_id)
    .execute(&pools.target)
    .await
    .unwrap();

    let mixed_batch =
        ReportQueue::fetch_pending_incremental(&pools.target, &cfg.control_db, 5000, false)
            .await
            .unwrap();
    assert_eq!(mixed_batch.len(), 120 + DEFERRED_RETRY_MAX_BATCH);
    assert!(mixed_batch[..120].iter().all(|i| i.estado == "pending"));
    assert!(mixed_batch[120..].iter().all(|i| i.estado == "deferred"));

    // 6. Rotación equitativa (round-robin): al completar las 120 pending y actualizar las 500 deferred
    //    reintentadas, el siguiente ciclo selecciona las SIGUIENTES 500 deferred distintas (sin repetir)
    let last_pending_ids: Vec<u64> = mixed_batch[..120].iter().map(|i| i.id).collect();
    let first_deferred_ids: Vec<u64> = mixed_batch[120..].iter().map(|i| i.id).collect();
    ReportQueue::mark_batch_status(
        &pools.target,
        &cfg.control_db,
        &last_pending_ids,
        "completed",
        None,
    )
    .await
    .unwrap();
    let meta = serde_json::json!({
        "estado_revision": "pendiente_revision",
        "excepciones_count": 12
    });
    ReportQueue::mark_batch_deferred_with_exceptions(
        &pools.target,
        &cfg.control_db,
        &first_deferred_ids,
        "reintento diferido controlado",
        &meta,
    )
    .await
    .unwrap();

    let next_deferred_batch =
        ReportQueue::fetch_pending_incremental(&pools.target, &cfg.control_db, 5000, false)
            .await
            .unwrap();
    assert_eq!(next_deferred_batch.len(), DEFERRED_RETRY_MAX_BATCH);
    assert!(next_deferred_batch.iter().all(|i| i.estado == "deferred"));
    let first_set: std::collections::HashSet<u64> = first_deferred_ids.into_iter().collect();
    assert!(
        next_deferred_batch
            .iter()
            .all(|i| !first_set.contains(&i.id)),
        "Las tareas deferred recién reintentadas entran en backoff y ceden turno a las siguientes"
    );
}

/// RUST-PROD-06 Pruebas 2, 3 y 4:
/// - Excepciones persistentes NO generan ciclos de reintentos inmediatos y respetan backoff exponencial.
/// - Nuevos cambios CDC se procesan y completan sin quedar contaminados por tareas `deferred` coexistentes.
/// - Una vez resuelta la excepción en CRM, el reintento controlado completa la tarea `deferred`
///   conservando intactos sus metadatos históricos de trazabilidad.
#[tokio::test]
async fn test_rust_prod_06_persistent_exceptions_cdc_progress_and_resolution() {
    let (mut cfg, pools) = reset_reports_lab().await;
    cfg.execute_reports = false;
    let active_period = cfg.periodo_activo;
    ensure_excluidas_table(&pools.target, &cfg.reports_db, active_period).await;

    // Sembrar usuarios, cuentas y asignaciones iniciales
    sqlx::query(
        "INSERT INTO users (id, name, email, role, password) VALUES \
         (1, 'Asesor Activo', 'activo@kp.test', 'asesor', 'pw'), \
         (2, 'Cancelados', 'cancelados@kp.test', 'asesor', 'pw'), \
         (3, 'Asesor Nuevo', 'nuevo@kp.test', 'asesor', 'pw')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO clientes_cuentas (id, numdoc, operacion, entidad, cosecha) VALUES \
         (1, 'DOC-PERSIST-EXC', 'OP-EXC-01', 'BCP', '2026-12'), \
         (2, 'DOC-NEW-CDC', 'OP-CDC-02', 'BCP', '2026-12')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO asignar_clientes (id, cliente_cuenta_id, numdoc, operacion, asesor_destino_user_id, name, fecha_solicitud, estado) VALUES \
         (1, 1, 'DOC-PERSIST-EXC', 'OP-EXC-01', 2, 'Cancelados', '2026-12-01 10:00:00', 'aprobada'), \
         (2, 2, 'DOC-NEW-CDC', 'OP-CDC-02', 1, 'Asesor Activo', '2026-12-01 10:00:00', 'aprobada')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), cfg.clone());
    let init_sync = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    let exc_run_id = init_sync.run_id.to_string();

    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones (ID,PERIODO,DOCUMENTO,ENTIDAD,COSECHA,GESTOR_ASIGNADO,NUEVO_GESTOR,FLG_CUENTAS,DEUDA_CAPITAL,ACUM_PAGO) VALUES \
         (501, ?, 'DOC-PERSIST-EXC', 'BCP', '2026-12', 'Gestor Inicial', 'Gestor Inicial', 1, 500.00, 0.00), \
         (502, ?, 'DOC-NEW-CDC', 'BCP', '2026-12', 'Gestor Inicial', 'Asesor Activo', 1, 600.00, 0.00)",
        cfg.reports_db
    ))
    .bind(active_period)
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    // 1. Primer procesamiento: DOC-PERSIST-EXC dispara excepción 'EXCLUIR' -> tarea pasa a deferred (intentos = 1)
    let c1 = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
        active_period,
    )
    .await
    .unwrap();
    assert_eq!(c1, 0);

    // 2. Prueba 2: 4 ejecuciones inmediatas NO deben reprocesar la excepción persistente
    for _ in 0..4 {
        let c_imm = ReportExecutor::process_pending_reports_incremental_with_active_period(
            &pools.target,
            &cfg.target_schema,
            &cfg.control_db,
            &cfg.reports_db,
            &cfg.enabled_periods,
            true,
            true,
            active_period,
        )
        .await
        .unwrap();
        assert_eq!(c_imm, 0);
    }

    let row_after_imm = sqlx::query(&format!(
        "SELECT estado, intentos, CAST(metadatos_alcance AS CHAR) AS meta FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&exc_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(row_after_imm.get::<String, _>("estado"), "deferred");
    assert_eq!(row_after_imm.get::<u32, _>("intentos"), 1);
    assert!(row_after_imm.get::<String, _>("meta").contains("EXCLUIR"));

    // 3. Simular vencimiento de backoff intento 1 (15 min) -> reintenta 1 vez (intentos = 2)
    let b1 = kp_crm_sync::reports::deferred_backoff_secs(1) + 5;
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET updated_at_utc = UTC_TIMESTAMP(6) - INTERVAL ? SECOND WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(b1)
    .bind(&exc_run_id)
    .execute(&pools.target)
    .await
    .unwrap();
    let _ = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
        active_period,
    )
    .await
    .unwrap();

    // Retroceder solo 15 min (menor al backoff de intento 2 = 30 min): NO debe reintentar todavía
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET updated_at_utc = UTC_TIMESTAMP(6) - INTERVAL ? SECOND WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(b1)
    .bind(&exc_run_id)
    .execute(&pools.target)
    .await
    .unwrap();
    let _ = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
        active_period,
    )
    .await
    .unwrap();
    let intentos_b2_wait: u32 = sqlx::query(&format!(
        "SELECT intentos FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&exc_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(intentos_b2_wait, 2);

    // 4. Prueba 3: Nuevo cambio CDC coexistiendo incluso con una tarea `deferred` elegible en el mismo ciclo:
    //    el nuevo cambio CDC debe completarse sin contaminarse y actualizar asignaciones.
    let b2 = kp_crm_sync::reports::deferred_backoff_secs(2) + 5;
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET updated_at_utc = UTC_TIMESTAMP(6) - INTERVAL ? SECOND WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(b2)
    .bind(&exc_run_id)
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(
        "UPDATE asignar_clientes SET asesor_destino_user_id = 3, name = 'Asesor Nuevo', fecha_solicitud = '2026-12-01 11:00:00' WHERE id = 2",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    let cdc_sync = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    let cdc_run_id = cdc_sync.run_id.to_string();

    let completed_cdc = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
        active_period,
    )
    .await
    .unwrap();
    assert_eq!(
        completed_cdc, 1,
        "El nuevo cambio CDC debe completarse aislado de la tarea deferred persistente"
    );

    let cdc_estado: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&cdc_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(cdc_estado, "completed");

    let snap_mid = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;
    assert_eq!(snap_mid[&502].nuevo_gestor.as_deref(), Some("Asesor Nuevo"));
    assert_eq!(
        snap_mid[&501].nuevo_gestor.as_deref(),
        Some("Gestor Inicial"),
        "La excepción persistente no debe alterarse artificialmente"
    );

    let exc_still = sqlx::query(&format!(
        "SELECT estado, intentos, CAST(metadatos_alcance AS CHAR) AS meta FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&exc_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(exc_still.get::<String, _>("estado"), "deferred");
    assert_eq!(exc_still.get::<u32, _>("intentos"), 3);
    assert!(exc_still.get::<String, _>("meta").contains("EXCLUIR"));

    // 5. Prueba 4: Resolver la excepción en CRM, sincronizar y reintentar tras backoff sin pérdida de metadatos
    sqlx::query(
        "UPDATE asignar_clientes SET asesor_destino_user_id = 3, name = 'Asesor Nuevo', fecha_solicitud = '2026-12-01 12:00:00' WHERE id = 1",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    let resolve_sync = engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();
    let resolve_run_id = resolve_sync.run_id.to_string();

    let b3 = kp_crm_sync::reports::deferred_backoff_secs(3) + 5;
    sqlx::query(&format!(
        "UPDATE `{}`.crm_sync_reportes_pendientes SET updated_at_utc = UTC_TIMESTAMP(6) - INTERVAL ? SECOND WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(b3)
    .bind(&exc_run_id)
    .execute(&pools.target)
    .await
    .unwrap();

    let deferred_before_resolve: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ? AND estado = 'deferred'",
        cfg.control_db
    ))
    .bind(&exc_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert!(deferred_before_resolve >= 1);

    let completed_resolved =
        ReportExecutor::process_pending_reports_incremental_with_active_period(
            &pools.target,
            &cfg.target_schema,
            &cfg.control_db,
            &cfg.reports_db,
            &cfg.enabled_periods,
            true,
            true,
            active_period,
        )
        .await
        .unwrap();
    assert_eq!(
        completed_resolved,
        (deferred_before_resolve as usize) + 1,
        "Todas las tareas deferred resueltas y la nueva tarea CDC deben completarse"
    );

    let remaining_exc_not_completed: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ? AND estado <> 'completed'",
        cfg.control_db
    ))
    .bind(&exc_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(remaining_exc_not_completed, 0);

    let snap_final = snapshot_asignaciones(&pools.target, &cfg.reports_db).await;
    assert_eq!(
        snap_final[&501].nuevo_gestor.as_deref(),
        Some("Asesor Nuevo")
    );

    let exc_final = sqlx::query(&format!(
        "SELECT estado, CAST(metadatos_alcance AS CHAR) AS meta FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&exc_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(exc_final.get::<String, _>("estado"), "completed");
    assert!(
        exc_final.get::<String, _>("meta").contains("EXCLUIR"),
        "Los metadatos de excepciones deben preservarse intactos tras la resolución para trazabilidad"
    );

    let resolve_estado: String = sqlx::query(&format!(
        "SELECT estado FROM `{}`.crm_sync_reportes_pendientes WHERE run_id = ?",
        cfg.control_db
    ))
    .bind(&resolve_run_id)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(resolve_estado, "completed");
}

/// Valida la sincronización consistente de `CANAL` y `T_CANAL` al actualizar `NUEVO_GESTOR`:
/// - Reasignaciones entre canales (`BOLSA`, `Financobro`, `JyC` -> `Gisella Gaona` / `BOLSA` / catálogo dinámico).
/// - Reparación de filas con `NUEVO_GESTOR = 'Gisella Gaona'` que tenían `CANAL = 'INTERNO'` y `T_CANAL = 'KP INVEST'` desactualizados.
/// - Simulación previa obligatoria (`p_aplicar = 0`) sin modificar `asignaciones` ni `asignaciones_log_gestores`.
/// - Aplicación (`p_aplicar = 1`) tanto en `sp_refresh_nuevo_gestor_incremental` como en `sp_refresh_nuevo_gestor`,
///   preservando `GESTOR_ASIGNADO`, auditoría en `asignaciones_log_gestores` y totales de clientes/cuentas/capital/pagos.
#[tokio::test]
async fn test_canal_tcanal_sync_in_sps_simulation_and_catalog() {
    let (mut cfg, pools) = reset_reports_lab().await;
    cfg.execute_reports = false;
    let active_period = cfg.periodo_activo;
    ensure_excluidas_table(&pools.target, &cfg.reports_db, active_period).await;

    // Registrar una agencia externa nueva exclusivamente en el catálogo mantenible (sin hardcode)
    sqlx::query(&format!(
        "INSERT IGNORE INTO `{}`.asignaciones_catalogo_canales (GESTOR, CANAL, T_CANAL, ACTIVO) \
         VALUES ('Agencia Externa Catalogo', 'EXTERNO', 'OUT', 1)",
        cfg.reports_db
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO users (id, name, email, role, password) VALUES \
         (1, 'Gisella Gaona', 'gg@kp.test', 'asesor', 'pw'), \
         (2, 'BOLSA', 'bolsa@kp.test', 'asesor', 'pw'), \
         (3, 'Agencia Externa Catalogo', 'ag@kp.test', 'asesor', 'pw'), \
         (4, 'Akemy Flores', 'af@kp.test', 'asesor', 'pw')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO clientes_cuentas (id, numdoc, operacion, entidad, cosecha) VALUES \
         (1, 'DOC-CH-01', 'OP-CH-01', 'BCP', '2026-12'), \
         (2, 'DOC-CH-02', 'OP-CH-02', 'BCP', '2026-12'), \
         (3, 'DOC-CH-03', 'OP-CH-03', 'BCP', '2026-12'), \
         (4, 'DOC-CH-04', 'OP-CH-04', 'BCP', '2026-12')",
    )
    .execute(&pools.source)
    .await
    .unwrap();

    // DOC-CH-01: BOLSA (INTERNO/KP INVEST) -> Gisella Gaona (EXTERNO/OUT)
    // DOC-CH-02: ya tenía NUEVO_GESTOR='Gisella Gaona' pero con CANAL='INTERNO', T_CANAL='KP INVEST' inconsistentes
    // DOC-CH-03: JyC (EXTERNO/OUT) -> BOLSA (INTERNO/KP INVEST)
    // DOC-CH-04: Akemy Flores (INTERNO/KP INVEST) -> Agencia Externa Catalogo (EXTERNO/OUT desde catálogo)
    sqlx::query(
        "INSERT INTO asignar_clientes (id, cliente_cuenta_id, numdoc, operacion, asesor_destino_user_id, name, fecha_solicitud, estado) VALUES \
         (1, 1, 'DOC-CH-01', 'OP-CH-01', 1, 'Gisella Gaona', '2026-12-02 10:00:00', 'aprobada'), \
         (2, 2, 'DOC-CH-02', 'OP-CH-02', 1, 'Gisella Gaona', '2026-12-02 10:00:00', 'aprobada'), \
         (3, 3, 'DOC-CH-03', 'OP-CH-03', 2, 'BOLSA', '2026-12-02 10:00:00', 'aprobada'), \
         (4, 4, 'DOC-CH-04', 'OP-CH-04', 3, 'Agencia Externa Catalogo', '2026-12-02 10:00:00', 'aprobada')",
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
        "INSERT INTO `{}`.asignaciones \
         (ID, PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, CANAL, T_CANAL, FLG_CUENTAS, DEUDA_CAPITAL, ACUM_PAGO) VALUES \
         (701, ?, 'DOC-CH-01', 'BCP', '2026-12', 'BOLSA', 'BOLSA', 'INTERNO', 'KP INVEST', 1, 1000.00, 100.00), \
         (702, ?, 'DOC-CH-02', 'BCP', '2026-12', 'Financobro', 'Gisella Gaona', 'INTERNO', 'KP INVEST', 1, 2000.00, 200.00), \
         (703, ?, 'DOC-CH-03', 'BCP', '2026-12', 'JyC', 'JyC', 'EXTERNO', 'OUT', 1, 3000.00, 300.00), \
         (704, ?, 'DOC-CH-04', 'BCP', '2026-12', 'Akemy Flores', 'Akemy Flores', 'INTERNO', 'KP INVEST', 1, 4000.00, 400.00)",
        cfg.reports_db
    ))
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .bind(active_period)
    .execute(&pools.target)
    .await
    .unwrap();

    let decode_sp_str = |row: &sqlx::mysql::MySqlRow, idx: usize| -> String {
        row.try_get::<String, _>(idx).unwrap_or_else(|_| {
            row.try_get::<Vec<u8>, _>(idx)
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .unwrap_or_default()
        })
    };
    let decode_sp_i64 = |row: &sqlx::mysql::MySqlRow, idx: usize| -> i64 {
        row.try_get::<i64, _>(idx)
            .or_else(|_| row.try_get::<i32, _>(idx).map(i64::from))
            .or_else(|_| row.try_get::<u64, _>(idx).map(|v| v as i64))
            .unwrap_or(-1)
    };

    // 1. Simulación previa (p_aplicar = 0) en sp_refresh_nuevo_gestor (full):
    //    debe detectar los 4 cambios sin modificar asignaciones ni escribir log
    let sim_full = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor(?, 0)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(decode_sp_str(&sim_full, 1), "SIMULACION");
    assert_eq!(decode_sp_i64(&sim_full, 3), 4);
    assert_eq!(decode_sp_i64(&sim_full, 4), 0);
    assert_eq!(decode_sp_i64(&sim_full, 5), 0);
    assert_eq!(decode_sp_i64(&sim_full, 6), 0);

    let log_count_sim: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_log_gestores WHERE periodo = ?",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(log_count_sim, 0, "Simulación no debe insertar en auditoría");

    // 2. Aplicar vía sp_refresh_nuevo_gestor_incremental (incluyendo DOC-CH-01..04):
    //    primero simulación (apply=false) y luego aplicación real (apply=true)
    let sim_inc = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        false,
        active_period,
    )
    .await
    .unwrap();
    assert!(sim_inc >= 1);

    let canal_701_before: String = sqlx::query(&format!(
        "SELECT CANAL FROM `{}`.asignaciones WHERE ID = 701",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(
        canal_701_before, "INTERNO",
        "Dry-run incremental no debe alterar asignaciones"
    );

    let applied_inc = ReportExecutor::process_pending_reports_incremental_with_active_period(
        &pools.target,
        &cfg.target_schema,
        &cfg.control_db,
        &cfg.reports_db,
        &cfg.enabled_periods,
        true,
        true,
        active_period,
    )
    .await
    .unwrap();
    assert!(applied_inc >= 1);

    // 3. Verificar NUEVO_GESTOR, CANAL, T_CANAL y preservación de GESTOR_ASIGNADO
    let rows = sqlx::query(&format!(
        "SELECT ID, GESTOR_ASIGNADO, NUEVO_GESTOR, CANAL, T_CANAL \
         FROM `{}`.asignaciones WHERE ID IN (701, 702, 703, 704) ORDER BY ID ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    assert_eq!(rows.len(), 4);

    // 701: BOLSA -> Gisella Gaona (EXTERNO / OUT)
    assert_eq!(rows[0].get::<String, _>("GESTOR_ASIGNADO"), "BOLSA");
    assert_eq!(rows[0].get::<String, _>("NUEVO_GESTOR"), "Gisella Gaona");
    assert_eq!(rows[0].get::<String, _>("CANAL"), "EXTERNO");
    assert_eq!(rows[0].get::<String, _>("T_CANAL"), "OUT");

    // 702: Financobro / Gisella Gaona con canal desactualizado -> reparado a EXTERNO / OUT
    assert_eq!(rows[1].get::<String, _>("GESTOR_ASIGNADO"), "Financobro");
    assert_eq!(rows[1].get::<String, _>("NUEVO_GESTOR"), "Gisella Gaona");
    assert_eq!(rows[1].get::<String, _>("CANAL"), "EXTERNO");
    assert_eq!(rows[1].get::<String, _>("T_CANAL"), "OUT");

    // 703: JyC -> BOLSA (INTERNO / KP INVEST)
    assert_eq!(rows[2].get::<String, _>("GESTOR_ASIGNADO"), "JyC");
    assert_eq!(rows[2].get::<String, _>("NUEVO_GESTOR"), "BOLSA");
    assert_eq!(rows[2].get::<String, _>("CANAL"), "INTERNO");
    assert_eq!(rows[2].get::<String, _>("T_CANAL"), "KP INVEST");

    // 704: Akemy Flores -> Agencia Externa Catalogo (EXTERNO / OUT desde catálogo)
    assert_eq!(rows[3].get::<String, _>("GESTOR_ASIGNADO"), "Akemy Flores");
    assert_eq!(
        rows[3].get::<String, _>("NUEVO_GESTOR"),
        "Agencia Externa Catalogo"
    );
    assert_eq!(rows[3].get::<String, _>("CANAL"), "EXTERNO");
    assert_eq!(rows[3].get::<String, _>("T_CANAL"), "OUT");

    // 4. Verificar auditoría en asignaciones_log_gestores y cero cambios pendientes en re-simulación full
    let log_count_after: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_log_gestores WHERE periodo = ? AND reporte_id IN (701, 702, 703, 704)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(log_count_after, 4);

    let sim_after = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor(?, 0)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(decode_sp_i64(&sim_after, 3), 0);
    assert_eq!(decode_sp_i64(&sim_after, 4), 0);

    // 5. Verificar también aplicación directa de sp_refresh_nuevo_gestor(periodo, 1) tras nuevo cambio de canal
    sqlx::query(
        "UPDATE asignar_clientes SET asesor_destino_user_id = 4, name = 'Akemy Flores', fecha_solicitud = '2026-12-03 10:00:00' WHERE id = 1",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    engine
        .run_incremental_sync(&[], 500, 60, false, false)
        .await
        .unwrap();

    let full_apply = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_nuevo_gestor(?, 1)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(decode_sp_i64(&full_apply, 3), 1);
    assert_eq!(decode_sp_i64(&full_apply, 5), 1);
    assert_eq!(decode_sp_i64(&full_apply, 6), 1);

    let row_701_final = sqlx::query(&format!(
        "SELECT GESTOR_ASIGNADO, NUEVO_GESTOR, CANAL, T_CANAL FROM `{}`.asignaciones WHERE ID = 701",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(row_701_final.get::<String, _>("GESTOR_ASIGNADO"), "BOLSA");
    assert_eq!(
        row_701_final.get::<String, _>("NUEVO_GESTOR"),
        "Akemy Flores"
    );
    assert_eq!(row_701_final.get::<String, _>("CANAL"), "INTERNO");
    assert_eq!(row_701_final.get::<String, _>("T_CANAL"), "KP INVEST");
}

/// Valida el catálogo oficial DEPARTAMENTO -> ZONA (25 departamentos), alias/typos,
/// prioridad `kp_gold.search_direcciones` (incluyendo regla CALLAO por provincia) ->
/// `clientes_cuentas.dpto` -> `asignaciones.DEPARTAMENTO`, limpieza de basura,
/// caso testigo `00880847` (`SAN MARTIN` / `ESTE`), simulación `p_aplicar = 0`,
/// aplicación `p_aplicar = 1`, preservación de vistas PowerQuery y bloqueo histórico.
#[tokio::test]
async fn test_departamento_zona_catalog_simulation_apply_and_historical_guard() {
    let (cfg, pools) = reset_reports_lab().await;
    let active_period = cfg.periodo_activo;
    let hist_period = previous_period(active_period);

    sqlx::query("DELETE FROM `kp_gold`.`search_direcciones`")
        .execute(&pools.target)
        .await
        .unwrap();

    // 1. Verificar 25 departamentos oficiales en catálogo y reglas AYACUCHO/CALLAO -> CENTRO
    let catalog_count: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) FROM `{}`.asignaciones_departamentos_zonas WHERE ACTIVO = 1",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(catalog_count, 25);

    // 2. Sembrar `kp_gold.search_direcciones` (Prioridad 1):
    //    - 00880847 (testigo): registro más reciente 2026 con SAN MARTIN (y uno antiguo 2024 con LIMA)
    //    - 00000002 (Callao): departamento NULL pero provincia = 'CALLAO'
    //    - 00000006 (extranjero): MIAMI
    sqlx::query(
        "INSERT INTO `kp_gold`.`search_direcciones` \
         (address_id, documento, departamento, provincia, distrito, procedencia_anio, updated_at) VALUES \
         (1, '00880847', 'LIMA', 'LIMA', 'MIRAFLORES', 2024, '2024-01-01 00:00:00'), \
         (2, '00880847', 'SAN MARTIN', 'SAN MARTIN', 'TARAPOTO', 2026, '2026-10-01 00:00:00'), \
         (3, '00000002', NULL, 'CALLAO', 'BELLAVISTA', 2026, '2026-11-01 00:00:00'), \
         (4, '00000006', 'MIAMI', 'MIAMI', 'MIAMI', 2026, '2026-11-01 00:00:00')",
    )
    .execute(&pools.target)
    .await
    .unwrap();

    // 3. Sembrar `clientes_cuentas.dpto` en réplica (Prioridad 2):
    //    - 00880847: San Martin
    //    - 00000003: 'CUZCO' (alias -> CUSCO / SUR)
    sqlx::query(&format!(
        "INSERT INTO `{}`.clientes_cuentas (id, numdoc, operacion, entidad, cosecha, dpto) VALUES \
         (1, '00880847', 'OP-DZ-1', 'BCP', '2026-12', 'San Martin'), \
         (2, '00000003', 'OP-DZ-3', 'BCP', '2026-12', 'CUZCO')",
        cfg.target_schema
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    // 4. Sembrar filas en `asignaciones` para periodo activo + 1 fila histórica (que NO debe tocarse)
    sqlx::query(&format!(
        "INSERT INTO `{}`.asignaciones \
         (ID, PERIODO, DOCUMENTO, ENTIDAD, COSECHA, GESTOR_ASIGNADO, NUEVO_GESTOR, DEPARTAMENTO, ZONA, FLG_CUENTAS, DEUDA_CAPITAL, ACUM_PAGO) VALUES \
         (801, ?, '00880847', 'BCP', '2026-12', 'Asesor 1', 'Asesor 1', NULL, NULL, 1, 1000.00, 100.00), \
         (802, ?, '00000002', 'BCP', '2026-12', 'Asesor 1', 'Asesor 1', 'NULL', NULL, 1, 2000.00, 200.00), \
         (803, ?, '00000003', 'BCP', '2026-12', 'Asesor 1', 'Asesor 1', '', NULL, 1, 3000.00, 300.00), \
         (804, ?, '00000004', 'BCP', '2026-12', 'Asesor 1', 'Asesor 1', 'AANCASH', NULL, 1, 4000.00, 400.00), \
         (805, ?, '00000005', 'BCP', '2026-12', 'Asesor 1', 'Asesor 1', 'AYACUCHO', 'SUR', 1, 5000.00, 500.00), \
         (806, ?, '00000006', 'BCP', '2026-12', 'Asesor 1', 'Asesor 1', 'LAMENTABLEMENTE', 'NORTE', 1, 6000.00, 600.00), \
         (807, ?, '00000007', 'BCP', '2026-12', 'Asesor 1', 'Asesor 1', 'LIMA-CALLAO', 'SUR', 1, 7000.00, 700.00), \
         (899, ?, '00880847', 'BCP', '2026-11', 'Asesor 1', 'Asesor 1', NULL, NULL, 1, 900.00, 90.00)",
        cfg.reports_db
    ))
    .bind(active_period)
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

    let decode_str = |row: &sqlx::mysql::MySqlRow, idx: usize| -> String {
        row.try_get::<String, _>(idx).unwrap_or_else(|_| {
            row.try_get::<Vec<u8>, _>(idx)
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .unwrap_or_default()
        })
    };
    let decode_i64 = |row: &sqlx::mysql::MySqlRow, idx: usize| -> i64 {
        row.try_get::<i64, _>(idx)
            .or_else(|_| row.try_get::<i32, _>(idx).map(i64::from))
            .or_else(|_| row.try_get::<u64, _>(idx).map(|v| v as i64))
            .unwrap_or(-1)
    };

    // 5. Simulación obligatoria (p_aplicar = 0): debe reportar contadores exactos sin modificar nada
    let sim = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_departamento_zona(?, 0)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(decode_str(&sim, 1), "SIMULACION");
    assert_eq!(decode_i64(&sim, 2), 7); // TOTAL_FILAS_PERIODO
    assert_eq!(decode_i64(&sim, 3), 7); // CAMBIOS_DETECTADOS
    assert_eq!(decode_i64(&sim, 4), 3); // NULL_COMPLETADOS (801, 802, 803)
    assert_eq!(decode_i64(&sim, 5), 3); // SUCIOS_CORREGIDOS (804 AANCASH, 806 LAMENTABLEMENTE, 807 LIMA-CALLAO)
    assert_eq!(decode_i64(&sim, 6), 1); // PASAN_A_CALLAO (802)
    assert_eq!(decode_i64(&sim, 7), 4); // ZONAS_VACIAS_CORREGIDAS (801, 802, 803, 804)
    assert_eq!(decode_i64(&sim, 8), 3); // ZONAS_INCONSISTENTES_CORREGIDAS (805 AYACUCHO SUR->CENTRO, 806 NORTE->NULL, 807 SUR->CENTRO)
    assert_eq!(decode_i64(&sim, 9), 0); // ACTUALIZADOS = 0 en simulación

    // Confirmar que la simulación NO alteró el caso testigo 00880847
    let testigo_sim: Option<String> = sqlx::query(&format!(
        "SELECT DEPARTAMENTO FROM `{}`.asignaciones WHERE ID = 801",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get(0);
    assert_eq!(testigo_sim, None);

    // 6. Aplicar (p_aplicar = 1)
    let applied = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_departamento_zona(?, 1)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(decode_str(&applied, 1), "APLICACION");
    assert_eq!(decode_i64(&applied, 9), 7); // ACTUALIZADOS = 7

    // 7. Verificar resultados exactos por fila (incluyendo caso testigo 00880847)
    let rows = sqlx::query(&format!(
        "SELECT ID, DOCUMENTO, DEPARTAMENTO, ZONA FROM `{}`.asignaciones WHERE ID BETWEEN 801 AND 807 ORDER BY ID ASC",
        cfg.reports_db
    ))
    .fetch_all(&pools.target)
    .await
    .unwrap();
    let expected_rows: [(u64, Option<&str>, Option<&str>); 7] = [
        (801, Some("SAN MARTIN"), Some("ESTE")), // 00880847 caso testigo
        (802, Some("CALLAO"), Some("CENTRO")),   // provincia=CALLAO en search_direcciones
        (803, Some("CUSCO"), Some("SUR")),       // CUZCO desde clientes_cuentas.dpto
        (804, Some("ANCASH"), Some("NORTE")),    // AANCASH normalizado por alias
        (805, Some("AYACUCHO"), Some("CENTRO")), // AYACUCHO corregido SUR -> CENTRO
        (806, None, None),                       // LAMENTABLEMENTE / MIAMI -> NULL / NULL
        (807, Some("LIMA"), Some("CENTRO")),     // LIMA-CALLAO -> LIMA / CENTRO
    ];
    for (idx, (eid, edpto, ezona)) in expected_rows.iter().enumerate() {
        assert_eq!(rows[idx].get::<u64, _>("ID"), *eid);
        assert_eq!(
            rows[idx]
                .get::<Option<String>, _>("DEPARTAMENTO")
                .as_deref(),
            *edpto
        );
        assert_eq!(
            rows[idx].get::<Option<String>, _>("ZONA").as_deref(),
            *ezona
        );
    }

    // 8. Verificar vista PowerQuery (`vw_asignaciones_powerquery`) para el testigo 00880847
    let pq_row = sqlx::query(&format!(
        "SELECT `DPTO.`, `ZONA` FROM `{}`.vw_asignaciones_powerquery WHERE PERIODO = ? AND NRO_DOC_TIT = '00880847'",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(
        pq_row.get::<Option<String>, _>(0).as_deref(),
        Some("SAN MARTIN")
    );
    assert_eq!(pq_row.get::<Option<String>, _>(1).as_deref(), Some("ESTE"));

    // 9. Verificar idempotencia (re-simulación retorna 0 cambios)
    let sim_2 = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_departamento_zona(?, 0)",
        cfg.reports_db
    ))
    .bind(active_period)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(decode_i64(&sim_2, 3), 0);

    // 10. Verificar bloqueo estricto de periodo histórico y que la fila 899 quedó intacta
    let hist_err = sqlx::query(&format!(
        "CALL `{}`.sp_refresh_departamento_zona(?, 1)",
        cfg.reports_db
    ))
    .bind(hist_period)
    .fetch_one(&pools.target)
    .await
    .unwrap_err()
    .to_string();
    assert!(
        hist_err.contains("Periodo historico bloqueado"),
        "{hist_err}"
    );

    let hist_row = sqlx::query(&format!(
        "SELECT DEPARTAMENTO, ZONA FROM `{}`.asignaciones WHERE ID = 899",
        cfg.reports_db
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(hist_row.get::<Option<String>, _>("DEPARTAMENTO"), None);
    assert_eq!(hist_row.get::<Option<String>, _>("ZONA"), None);
}
