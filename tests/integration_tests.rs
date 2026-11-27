#![allow(unused_imports)]

use kp_crm_sync::audit::AuditLogger;
use kp_crm_sync::cdc::contract::{CdcAction, CdcRecord};
use kp_crm_sync::cdc::MariaDbDirtyTableReader;
use kp_crm_sync::config::AppConfig;
use kp_crm_sync::database::{DatabaseService, DbPools};
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::reconciliation::ReconciliationEngine;
use kp_crm_sync::reports::{ReportExecutor, ReportQueue};
use kp_crm_sync::sync::lock::DistributedSyncLock;
use kp_crm_sync::sync::SyncEngine;
use sqlx::Row;
use uuid::Uuid;

async fn setup_pools() -> DbPools {
    let _ = dotenvy::dotenv();
    let config = AppConfig::load().expect("Configuracion debe cargar");
    DbPools::init(&config)
        .await
        .expect("Debe conectar a bases de datos de prueba")
}

#[tokio::test]
async fn test_database_connectivity_and_versions() {
    let pools = setup_pools().await;

    let source_ver = DatabaseService::get_db_version(&pools.source, "Origen")
        .await
        .expect("Debe obtener versión de origen");
    let target_ver = DatabaseService::get_db_version(&pools.target, "Destino")
        .await
        .expect("Debe obtener versión de destino");

    assert!(
        source_ver.to_lowercase().contains("maria") || source_ver.contains("11."),
        "Origen debe ser MariaDB: {}",
        source_ver
    );
    assert!(
        target_ver.contains("8.0"),
        "Destino debe ser MySQL 8.0: {}",
        target_ver
    );
}

#[tokio::test]
async fn test_table_existence_checks() {
    let pools = setup_pools().await;

    let exists_ac =
        DatabaseService::table_exists(&pools.target, "kp_crm_replica", "asignar_clientes")
            .await
            .expect("Verificación de tabla falló");
    assert!(
        exists_ac,
        "Tabla asignar_clientes debe existir en kp_crm_replica"
    );

    let exists_control =
        DatabaseService::table_exists(&pools.target, "kp_control", "crm_sync_cambios")
            .await
            .expect("Verificación de tabla control falló");
    assert!(
        exists_control,
        "Tabla crm_sync_cambios debe existir en kp_control"
    );
}

#[tokio::test]
async fn test_distributed_sync_lock_prevents_concurrency() {
    let pools = setup_pools().await;
    let run_id_a = Uuid::new_v4();
    let run_id_b = Uuid::new_v4();

    let mut lock_a = DistributedSyncLock::new(pools.target.clone(), run_id_a);
    let mut lock_b = DistributedSyncLock::new(pools.target.clone(), run_id_b);

    // Proceso A adquiere el lock
    lock_a
        .acquire(5)
        .await
        .expect("Proceso A debe adquirir el lock");

    // Proceso B intenta adquirir y debe fallar
    let res_b = lock_b.acquire(1).await;
    assert!(
        res_b.is_err(),
        "Proceso B no debe poder adquirir el lock mientras A lo retiene"
    );

    // Proceso A libera el lock
    lock_a
        .release()
        .await
        .expect("Proceso A debe liberar el lock");

    // Ahora Proceso B sí puede adquirir
    lock_b
        .acquire(5)
        .await
        .expect("Proceso B ahora debe poder adquirir el lock");
    lock_b
        .release()
        .await
        .expect("Proceso B debe liberar el lock");
}

#[tokio::test]
async fn test_incremental_cdc_lifecycle_insert_update_delete() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config);

    let test_numdoc = "00889901";
    let test_operacion = "000776655441";
    let rev_insert = Uuid::new_v4().to_string();

    // 1. Limpieza previa por si quedó de pruebas anteriores
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE numdoc = ? AND operacion = ?")
        .bind(test_numdoc)
        .bind(test_operacion)
        .execute(&pools.source)
        .await;

    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE numdoc = ? AND operacion = ?")
        .bind(test_numdoc)
        .bind(test_operacion)
        .execute(&pools.target)
        .await;

    // 2. INSERT en origen
    let insert_src =
        sqlx::query("INSERT INTO asignar_clientes (numdoc, operacion, name) VALUES (?, ?, ?)")
            .bind(test_numdoc)
            .bind(test_operacion)
            .bind("Gestor Piloto Uno")
            .execute(&pools.source)
            .await
            .expect("Debe insertar en origen");

    let row_id = insert_src.last_insert_id().to_string();

    // Evento CDC en origen
    sqlx::query(
        "INSERT INTO crm_sync_dirty (tabla, fila_id, accion, revision_id, created_at_utc) \
         VALUES ('asignar_clientes', ?, 'INSERT', ?, UTC_TIMESTAMP(6))",
    )
    .bind(&row_id)
    .bind(&rev_insert)
    .execute(&pools.source)
    .await
    .expect("Debe insertar en crm_sync_dirty");

    // Ejecutar motor incremental (Fase INSERT)
    let summary_insert = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 100, 60, false, false)
        .await
        .expect("Sync incremental debe ejecutarse");

    assert!(
        summary_insert.inserts >= 1,
        "Debe haber detectado al menos 1 inserción"
    );

    // Validar réplica en MySQL VPS
    let row_replica =
        sqlx::query("SELECT name FROM asignar_clientes WHERE numdoc = ? AND operacion = ?")
            .bind(test_numdoc)
            .bind(test_operacion)
            .fetch_one(&pools.target)
            .await
            .expect("Debe encontrar fila en réplica");

    let replica_name: String = row_replica.get("name");
    assert_eq!(replica_name, "Gestor Piloto Uno");

    // Validar auditoría en kp_control.crm_sync_cambios
    let audit_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM kp_control.crm_sync_cambios WHERE tabla = 'asignar_clientes' AND fila_id = ? AND accion = 'INSERT'",
    )
    .bind(&row_id)
    .fetch_one(&pools.target)
    .await
    .expect("Debe leer auditoría");
    assert_eq!(audit_cnt, 1, "Debe existir registro de auditoría INSERT");

    // Validar ACK en Hostinger: la revisión ya no debe estar en dirty
    let dirty_cnt: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM crm_sync_dirty WHERE revision_id = ?")
            .bind(&rev_insert)
            .fetch_one(&pools.source)
            .await
            .expect("Debe consultar dirty");
    assert_eq!(
        dirty_cnt, 0,
        "La revisión confirmada debe eliminarse de dirty"
    );

    // 3. UPDATE en origen
    let rev_update = Uuid::new_v4().to_string();
    sqlx::query("UPDATE asignar_clientes SET name = ? WHERE id = ?")
        .bind("Gestor Reasignado Dos")
        .bind(&row_id)
        .execute(&pools.source)
        .await
        .expect("Debe actualizar en origen");

    sqlx::query(
        "INSERT INTO crm_sync_dirty (tabla, fila_id, accion, revision_id, created_at_utc) \
         VALUES ('asignar_clientes', ?, 'UPDATE', ?, UTC_TIMESTAMP(6))",
    )
    .bind(&row_id)
    .bind(&rev_update)
    .execute(&pools.source)
    .await
    .expect("Debe insertar UPDATE en crm_sync_dirty");

    let summary_update = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 100, 60, false, false)
        .await
        .expect("Sync update debe ejecutarse");

    assert!(
        summary_update.updates >= 1,
        "Debe haber detectado al menos 1 actualización"
    );

    let row_updated = sqlx::query("SELECT name FROM asignar_clientes WHERE id = ?")
        .bind(&row_id)
        .fetch_one(&pools.target)
        .await
        .expect("Debe encontrar fila actualizada");

    let updated_name: String = row_updated.get("name");
    assert_eq!(updated_name, "Gestor Reasignado Dos");

    // 4. DELETE en origen
    let rev_delete = Uuid::new_v4().to_string();
    sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(&row_id)
        .execute(&pools.source)
        .await
        .expect("Debe eliminar en origen");

    sqlx::query(
        "INSERT INTO crm_sync_dirty (tabla, fila_id, accion, revision_id, created_at_utc) \
         VALUES ('asignar_clientes', ?, 'DELETE', ?, UTC_TIMESTAMP(6))",
    )
    .bind(&row_id)
    .bind(&rev_delete)
    .execute(&pools.source)
    .await
    .expect("Debe insertar DELETE en crm_sync_dirty");

    let summary_delete = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 100, 60, false, false)
        .await
        .expect("Sync delete debe ejecutarse");

    assert!(
        summary_delete.deletes >= 1,
        "Debe haber detectado al menos 1 eliminación"
    );

    let exists_target = sqlx::query("SELECT COUNT(*) AS cnt FROM asignar_clientes WHERE id = ?")
        .bind(&row_id)
        .fetch_one(&pools.target)
        .await
        .expect("Debe consultar réplica");

    let cnt_replica: i64 = exists_target.get("cnt");
    assert_eq!(
        cnt_replica, 0,
        "Fila eliminada en origen ya no debe existir en réplica"
    );
}

#[tokio::test]
async fn test_idempotent_retry_after_commit_does_not_duplicate() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config);

    let test_numdoc = "00889902";
    let test_operacion = "000776655442";
    let revision_id = Uuid::new_v4().to_string();

    // Limpieza previa
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE numdoc = ? AND operacion = ?")
        .bind(test_numdoc)
        .bind(test_operacion)
        .execute(&pools.source)
        .await;

    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE numdoc = ? AND operacion = ?")
        .bind(test_numdoc)
        .bind(test_operacion)
        .execute(&pools.target)
        .await;

    let _ = sqlx::query("DELETE FROM crm_sync_dirty WHERE revision_id = ?")
        .bind(&revision_id)
        .execute(&pools.source)
        .await;

    let _ = sqlx::query("DELETE FROM kp_control.crm_sync_cdc_revisions WHERE revision_id = ?")
        .bind(&revision_id)
        .execute(&pools.target)
        .await;

    let insert_src =
        sqlx::query("INSERT INTO asignar_clientes (numdoc, operacion, name) VALUES (?, ?, ?)")
            .bind(test_numdoc)
            .bind(test_operacion)
            .bind("Gestor Idempotente")
            .execute(&pools.source)
            .await
            .expect("Debe insertar");

    let row_id = insert_src.last_insert_id().to_string();

    // Simular que el evento dirty existe
    sqlx::query(
        "INSERT INTO crm_sync_dirty (tabla, fila_id, accion, revision_id, created_at_utc) \
         VALUES ('asignar_clientes', ?, 'INSERT', ?, UTC_TIMESTAMP(6))",
    )
    .bind(&row_id)
    .bind(&revision_id)
    .execute(&pools.source)
    .await
    .expect("Debe insertar dirty");

    // Primera ejecución: aplica el cambio
    let sum1 = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 100, 60, false, false)
        .await
        .expect("Debe sincronizar primera vez");
    assert_eq!(sum1.inserts, 1);

    // Simular que por caída de red, la confirmación no llegó a origen y el registro dirty sigue ahí
    sqlx::query(
        "INSERT INTO crm_sync_dirty (tabla, fila_id, accion, revision_id, created_at_utc) \
         VALUES ('asignar_clientes', ?, 'INSERT', ?, UTC_TIMESTAMP(6))",
    )
    .bind(&row_id)
    .bind(&revision_id)
    .execute(&pools.source)
    .await
    .expect("Debe reinsertar dirty simulando fallo en ACK");

    // Segunda ejecución: debe detectar que la revisión ya fue aplicada (idempotencia)
    let sum2 = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 100, 60, false, false)
        .await
        .expect("Debe procesar segunda vez con idempotencia");

    assert_eq!(sum2.inserts, 0, "No debe reinsertar");
    assert_eq!(sum2.no_ops, 1, "Debe considerarse No-op");

    // Limpieza
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(&row_id)
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(&row_id)
        .execute(&pools.target)
        .await;
}

#[tokio::test]
async fn test_report_refresh_procedure_updates_nuevo_gestor_only() {
    let pools = setup_pools().await;

    let test_numdoc = "00889903";
    let test_operacion = "000776655443";

    // Limpieza previa
    let _ = sqlx::query(
        "DELETE FROM asignar_clientes WHERE id = 9001 OR (numdoc = ? AND operacion = ?)",
    )
    .bind(test_numdoc)
    .bind(test_operacion)
    .execute(&pools.target)
    .await;

    let _ = sqlx::query(
        "DELETE FROM kp_reportes.asignaciones WHERE id = 9001 OR (numdoc = ? AND operacion = ?)",
    )
    .bind(test_numdoc)
    .bind(test_operacion)
    .execute(&pools.target)
    .await;

    // 1. Insertar fila en replica
    let _ = sqlx::query("REPLACE INTO kp_crm_replica.asignar_clientes (id, numdoc, operacion, name) VALUES (9001, ?, ?, ?)")
        .bind(test_numdoc)
        .bind(test_operacion)
        .bind("Asesor Nuevo Aprobado")
        .execute(&pools.target)
        .await;

    // 2. Insertar fila en kp_reportes.asignaciones con GESTOR_ASIGNADO histórico
    let _ = sqlx::query(
        "REPLACE INTO kp_reportes.asignaciones (id, periodo, numdoc, operacion, GESTOR_ASIGNADO, NUEVO_GESTOR, estado_asignacion) \
         VALUES (9001, 202611, ?, ?, 'GESTOR HISTORICO ORIGINAL', NULL, 'ACTIVO')",
    )
    .bind(test_numdoc)
    .bind(test_operacion)
    .execute(&pools.target)
    .await;

    // 3. Ejecutar simulación (dry-run = apply false)
    let sim_affected = ReportExecutor::refresh_nuevo_gestor(&pools.target, 202611, false)
        .await
        .expect("Simulación debe correr");
    assert!(
        sim_affected >= 1,
        "Debe detectar al menos 1 fila para modificar"
    );

    // Verificar que en simulación NUEVO_GESTOR siga NULL
    let row_sim = sqlx::query(
        "SELECT NUEVO_GESTOR, GESTOR_ASIGNADO FROM kp_reportes.asignaciones WHERE id = 9001",
    )
    .fetch_one(&pools.target)
    .await
    .unwrap();
    let nuevo_gestor_sim: Option<String> = row_sim.get("NUEVO_GESTOR");
    assert_eq!(nuevo_gestor_sim, None);

    // 4. Ejecutar apply
    let real_affected = ReportExecutor::refresh_nuevo_gestor(&pools.target, 202611, true)
        .await
        .expect("Apply debe correr");
    assert!(real_affected >= 1);

    // Verificar que NUEVO_GESTOR cambió y GESTOR_ASIGNADO NO cambió
    let row_applied = sqlx::query(
        "SELECT NUEVO_GESTOR, GESTOR_ASIGNADO FROM kp_reportes.asignaciones WHERE id = 9001",
    )
    .fetch_one(&pools.target)
    .await
    .unwrap();

    let nuevo_gestor: Option<String> = row_applied.get("NUEVO_GESTOR");
    let gestor_asignado: String = row_applied.get("GESTOR_ASIGNADO");

    assert_eq!(nuevo_gestor, Some("Asesor Nuevo Aprobado".into()));
    assert_eq!(
        gestor_asignado, "GESTOR HISTORICO ORIGINAL",
        "GESTOR_ASIGNADO NUNCA debe modificarse"
    );
}

#[tokio::test]
async fn test_full_reconciliation_streaming() {
    let pools = setup_pools().await;
    let engine = ReconciliationEngine::new(pools.source.clone(), pools.target.clone(), 202611);

    // Reconciliación en modo simulación (dry-run) sobre asignar_clientes
    let stats = engine
        .reconcile_table(CrmTable::AsignarClientes, 50, false, true)
        .await
        .expect("Reconciliación debe correr");

    assert!(
        stats.total_source >= 3,
        "Debe haber leído las filas sintéticas de origen"
    );
}
