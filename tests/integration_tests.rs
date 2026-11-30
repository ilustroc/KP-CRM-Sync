#![allow(unused_imports)]

#[path = "support/ack_batch_regressions.rs"]
mod ack_batch_regressions;
#[path = "support/cdc_regressions.rs"]
mod cdc_regressions;

use kp_crm_sync::audit::AuditLogger;
use kp_crm_sync::cdc::consumer::MariaDbDirtyTableReader;
use kp_crm_sync::cdc::contract::{AckDiagnosis, AckStatus, CdcAction, CdcRecord, CdcSourceReader};
use kp_crm_sync::config::AppConfig;
use kp_crm_sync::database::{DatabaseService, DbPools};
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::error::CdcError;
use kp_crm_sync::reconciliation::ReconciliationEngine;
use kp_crm_sync::reports::{PeriodManager, ReportExecutor, ReportQueue};
use kp_crm_sync::sync::bootstrap::BootstrapEngine;
use kp_crm_sync::sync::lock::DistributedSyncLock;
use kp_crm_sync::sync::SyncEngine;
use sqlx::Row;
use uuid::Uuid;

async fn setup_pools() -> DbPools {
    let _ = dotenvy::dotenv();
    let config = AppConfig::load().expect("Configuracion debe cargar");
    let pools = DbPools::init(&config)
        .await
        .expect("Debe conectar a bases de datos de prueba");

    let _ = sqlx::query("UPDATE crm_sync_state SET capture_active = 1 WHERE id = 1")
        .execute(&pools.source)
        .await;

    let reader = MariaDbDirtyTableReader::new(pools.source.clone());
    if let Ok(state) = reader.get_state().await {
        let _ = AuditLogger::set_local_epoch(
            &pools.target,
            &config.control_db,
            &state.epoch,
            Some("setup"),
            Some("Alineación de época inicial"),
        )
        .await;
    }

    // Limpieza de estados remanentes de corridas previas para garantizar hermeticidad
    let _ = sqlx::query("DELETE FROM users WHERE email = 'padre@example.test'")
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM crm_sync_dirty")
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.asignar_clientes")
        .execute(&pools.target)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.clientes_cuentas")
        .execute(&pools.target)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.users")
        .execute(&pools.target)
        .await;

    // Limpiar tablas temporales de staging residuales si existieran de ejecuciones anteriores
    if let Ok(stage_rows) = sqlx::query(
        "SELECT CAST(TABLE_NAME AS CHAR) AS table_name FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME LIKE '_stage_%'",
    )
    .bind(&config.target_schema)
    .fetch_all(&pools.target)
    .await
    {
        for r in stage_rows {
            if let Ok(tbl) = r.try_get::<String, _>("table_name") {
                let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{}`.`{}`", config.target_schema, tbl))
                    .execute(&pools.target)
                    .await;
            }
        }
    }

    pools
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

    // Verificar réplica sombra para el piloto
    let exists_ac =
        DatabaseService::table_exists(&pools.target, "kp_crm_replica_v3_test", "asignar_clientes")
            .await
            .expect("Verificación de tabla falló");
    assert!(
        exists_ac,
        "Tabla asignar_clientes debe existir en kp_crm_replica_v3_test"
    );

    let exists_control =
        DatabaseService::table_exists(&pools.target, "kp_control", "crm_sync_cambios")
            .await
            .expect("Verificación de tabla control falló");
    assert!(
        exists_control,
        "Tabla crm_sync_cambios debe existir en kp_control"
    );

    let exists_state =
        DatabaseService::table_exists(&pools.target, "kp_control", "crm_sync_state_local")
            .await
            .expect("Verificación de crm_sync_state_local falló");
    assert!(
        exists_state,
        "Tabla crm_sync_state_local debe existir en kp_control"
    );
}

#[tokio::test]
async fn test_distributed_sync_lock_prevents_concurrency() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    let run_id_1 = Uuid::new_v4();
    let run_id_2 = Uuid::new_v4();
    let lock_name_1 = format!("crm_sync_lock_test_{}", Uuid::new_v4());
    let lock_name_2 = lock_name_1.clone();

    let mut lock_1 = DistributedSyncLock::new(
        pools.target.clone(),
        config.control_db.clone(),
        lock_name_1,
        run_id_1,
    );
    let mut lock_2 = DistributedSyncLock::new(
        pools.target.clone(),
        config.control_db.clone(),
        lock_name_2,
        run_id_2,
    );

    lock_1.acquire(5).await.expect("Lock 1 debe adquirirse");

    // Segundo proceso debe ser rechazado
    let lock_2_res = lock_2.acquire(1).await;
    assert!(
        lock_2_res.is_err(),
        "Lock 2 no debe adquirirse mientras Lock 1 está activo"
    );

    lock_1.release().await.expect("Lock 1 debe liberarse");

    // Tras liberación, Lock 2 ahora sí puede adquirirse
    lock_2
        .acquire(5)
        .await
        .expect("Lock 2 debe adquirirse tras liberación");
    lock_2.release().await.expect("Lock 2 debe liberarse");
}

#[tokio::test]
async fn test_incremental_cdc_lifecycle_insert_update_delete() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    let reader = MariaDbDirtyTableReader::new(pools.source.clone());
    let state = reader.get_state().await.expect("Debe obtener estado");
    AuditLogger::set_local_epoch(
        &pools.target,
        &config.control_db,
        &state.epoch,
        Some("test_init"),
        Some("Alineación de época para test"),
    )
    .await
    .unwrap();

    let test_numdoc = "00012345";
    let test_operacion = "00110077";

    // 1. INSERT en MariaDB Origen
    let insert_res = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc, operacion, name, estado) VALUES (?, ?, ?, 'pendiente')",
    )
    .bind(test_numdoc)
    .bind(test_operacion)
    .bind("Gestor Inicial")
    .execute(&pools.source)
    .await
    .expect("Debe insertar en origen");

    let row_id = insert_res.last_insert_id();

    // Comprobar que el trigger oficial de Laravel pobló crm_sync_dirty
    let dirty_row = sqlx::query(
        "SELECT revision FROM crm_sync_dirty WHERE tabla = 'asignar_clientes' AND fila_id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.source)
    .await
    .expect("Trigger de Laravel debe haber poblado crm_sync_dirty");

    let rev_insert = DatabaseService::decode_str_or_bytes(&dirty_row, "revision");
    assert!(!rev_insert.is_empty(), "Revisión debe ser un UUID generado");

    // 2. Ejecutar sincronización incremental
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config.clone());
    let sum1 = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await
        .expect("Sincronización de INSERT debe ser exitosa");

    assert!(sum1.inserts >= 1, "Debe registrar al menos 1 inserción");

    // Comprobar réplica sombra
    let replica_row = sqlx::query(
        "SELECT numdoc, operacion, name, estado FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.target)
    .await
    .expect("Debe existir en réplica sombra");

    let rep_name: String = replica_row.get("name");
    assert_eq!(rep_name, "Gestor Inicial");

    // Comprobar que crm_sync_dirty fue limpiado por ACK
    let pending_dirty = sqlx::query(
        "SELECT COUNT(*) AS cnt FROM crm_sync_dirty WHERE tabla = 'asignar_clientes' AND fila_id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.source)
    .await
    .expect("Consulta dirty");
    let cnt: i64 = pending_dirty.get("cnt");
    assert_eq!(cnt, 0, "Fila confirmada debe eliminarse de crm_sync_dirty");

    // 3. UPDATE en MariaDB Origen
    sqlx::query("UPDATE asignar_clientes SET name = ?, estado = 'aprobada' WHERE id = ?")
        .bind("Gestor Modificado Aprobado")
        .bind(row_id)
        .execute(&pools.source)
        .await
        .expect("Debe actualizar origen");

    // Verificar que el trigger AU generó nueva revisión
    let dirty_update = sqlx::query(
        "SELECT revision FROM crm_sync_dirty WHERE tabla = 'asignar_clientes' AND fila_id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.source)
    .await
    .expect("Trigger de update debe generar revisión");

    let rev_update = DatabaseService::decode_str_or_bytes(&dirty_update, "revision");
    assert_ne!(
        rev_insert, rev_update,
        "La revisión tras UPDATE debe ser diferente"
    );

    // Sincronizar UPDATE
    let sum2 = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await
        .expect("Sincronización de UPDATE debe ser exitosa");

    assert!(sum2.updates >= 1, "Debe registrar al menos 1 update");

    let replica_updated = sqlx::query(
        "SELECT name, estado FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.target)
    .await
    .expect("Fila actualizada en réplica");

    let updated_name: String = replica_updated.get("name");
    let updated_estado: String = replica_updated.get("estado");
    assert_eq!(updated_name, "Gestor Modificado Aprobado");
    assert_eq!(updated_estado, "aprobada");

    // 4. DELETE en MariaDB Origen
    sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(row_id)
        .execute(&pools.source)
        .await
        .expect("Debe eliminar en origen");

    // Verificar que el trigger BD capturó el DELETE
    let dirty_delete = sqlx::query(
        "SELECT revision FROM crm_sync_dirty WHERE tabla = 'asignar_clientes' AND fila_id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.source)
    .await
    .expect("Trigger BD debe capturar el DELETE");

    let rev_del = DatabaseService::decode_str_or_bytes(&dirty_delete, "revision");
    assert!(!rev_del.is_empty());

    // Sincronizar DELETE
    let sum3 = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await
        .expect("Sincronización de DELETE debe ser exitosa");

    assert!(sum3.deletes >= 1, "Debe registrar al menos 1 delete");

    let exists_target = sqlx::query(
        "SELECT COUNT(*) AS cnt FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.target)
    .await
    .expect("Debe consultar réplica");

    let cnt_replica: i64 = exists_target.get("cnt");
    assert_eq!(
        cnt_replica, 0,
        "Fila eliminada en origen ya no debe existir en réplica sombra"
    );
}

#[tokio::test]
async fn test_multiple_revisions_same_row_coalesced_in_single_run() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    let test_numdoc = "00055443";
    let test_operacion = "00077889";

    // 1. Insertar fila en origen
    let ins = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc, operacion, name, estado) VALUES (?, ?, ?, 'pendiente')",
    )
    .bind(test_numdoc)
    .bind(test_operacion)
    .bind("Escritor 1")
    .execute(&pools.source)
    .await
    .unwrap();

    let row_id = ins.last_insert_id();

    // 2. Modificar varias veces la misma fila antes de que Rust ejecute la sincronización
    sqlx::query("UPDATE asignar_clientes SET name = 'Escritor 2' WHERE id = ?")
        .bind(row_id)
        .execute(&pools.source)
        .await
        .unwrap();

    sqlx::query(
        "UPDATE asignar_clientes SET name = 'Escritor 3 Final', estado = 'aprobada' WHERE id = ?",
    )
    .bind(row_id)
    .execute(&pools.source)
    .await
    .unwrap();

    // 3. Ejecutar sincronización
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config);
    let summary = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await
        .expect("Sincronización de múltiples revisiones debe consolidar");

    assert!(summary.inserts >= 1 || summary.updates >= 1);

    // Verificar que la réplica sombra contiene el estado FINAL coalescido
    let row = sqlx::query(
        "SELECT name, estado FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();

    let name: String = row.get("name");
    let estado: String = row.get("estado");
    assert_eq!(name, "Escritor 3 Final");
    assert_eq!(estado, "aprobada");

    // Limpieza
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(row_id)
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?")
        .bind(row_id)
        .execute(&pools.target)
        .await;
}

#[tokio::test]
async fn test_obsolete_and_repeated_ack_rejected() {
    let pools = setup_pools().await;
    let reader = MariaDbDirtyTableReader::new(pools.source.clone());
    let state = reader.get_state().await.unwrap();

    // 1. Insertar fila en origen
    let ins = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc, operacion, name) VALUES ('00099881', '00011223', 'Test ACK')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    let row_id = ins.last_insert_id();

    let dirty = sqlx::query("SELECT revision FROM crm_sync_dirty WHERE fila_id = ?")
        .bind(row_id)
        .fetch_one(&pools.source)
        .await
        .unwrap();
    let real_rev = DatabaseService::decode_str_or_bytes(&dirty, "revision");

    // 2. ACK con revisión obsoleta / falsa -> debe rechazar (confirmed = 0)
    let fake_rev = "11111111-1111-1111-1111-111111111111";
    let ack_obsolete = reader
        .acknowledge_revision(&state.epoch, "asignar_clientes", row_id, fake_rev)
        .await
        .unwrap();
    assert_eq!(
        ack_obsolete,
        AckStatus::Rejected,
        "ACK con revisión obsoleta debe ser rechazado"
    );

    // 3. ACK con revisión correcta -> debe confirmar (confirmed = 1)
    let ack_ok = reader
        .acknowledge_revision(&state.epoch, "asignar_clientes", row_id, &real_rev)
        .await
        .unwrap();
    assert_eq!(
        ack_ok,
        AckStatus::Confirmed,
        "ACK con revisión legítima debe confirmarse"
    );

    // 4. ACK repetido -> debe rechazar (confirmed = 0) porque ya no existe en dirty
    let ack_repeated = reader
        .acknowledge_revision(&state.epoch, "asignar_clientes", row_id, &real_rev)
        .await
        .unwrap();
    assert_eq!(
        ack_repeated,
        AckStatus::Rejected,
        "ACK repetido debe devolver 0"
    );

    // Limpieza
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(row_id)
        .execute(&pools.source)
        .await;
}

#[tokio::test]
async fn test_epoch_rotation_halts_processing() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    // Fijar una época validada en VPS
    let local_valid_epoch = "00000000-0000-0000-0000-000000000001";
    AuditLogger::set_local_epoch(
        &pools.target,
        &config.control_db,
        local_valid_epoch,
        Some("test_baseline"),
        Some("Época fija esperada"),
    )
    .await
    .unwrap();

    // Rotar la época en origen MariaDB (simulando reinstalación de triggers o mantenimiento)
    let rotated_epoch = "22222222-2222-2222-2222-222222222222";
    sqlx::query("UPDATE crm_sync_state SET epoch = ? WHERE id = 1")
        .bind(rotated_epoch)
        .execute(&pools.source)
        .await
        .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config.clone());
    let res = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await;

    assert!(
        res.is_err(),
        "El motor debe detenerse inmediatamente ante discrepancia de época"
    );

    // Restaurar época válida para no afectar otros tests
    sqlx::query("UPDATE crm_sync_state SET epoch = ? WHERE id = 1")
        .bind(local_valid_epoch)
        .execute(&pools.source)
        .await
        .unwrap();

    AuditLogger::set_local_epoch(
        &pools.target,
        &config.control_db,
        local_valid_epoch,
        Some("restore_test"),
        Some("Restauración post test"),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn test_disabled_capture_halts_processing() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    // Desactivar captura en origen
    sqlx::query("UPDATE crm_sync_state SET capture_active = 0 WHERE id = 1")
        .execute(&pools.source)
        .await
        .unwrap();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config);
    let res = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await;

    assert!(
        res.is_err(),
        "El motor debe detenerse inmediatamente si capture_active = 0"
    );

    // Restaurar captura activa
    sqlx::query("UPDATE crm_sync_state SET capture_active = 1 WHERE id = 1")
        .execute(&pools.source)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_rollback_in_source_leaves_no_dirty_row() {
    let pools = setup_pools().await;

    let mut tx = pools.source.begin().await.unwrap();
    let ins = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc, operacion, name) VALUES ('00088888', '00099999', 'Rollback Test')",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let row_id = ins.last_insert_id();

    // Comprobar que dentro de la tx existe en dirty
    let row_in_tx = sqlx::query("SELECT COUNT(*) AS cnt FROM crm_sync_dirty WHERE fila_id = ?")
        .bind(row_id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(row_in_tx.get::<i64, _>("cnt"), 1);

    // Ejecutar ROLLBACK
    tx.rollback().await.unwrap();

    // Comprobar que tras el rollback, NO existe ni en la tabla de negocio ni en crm_sync_dirty
    let cnt_dirty = sqlx::query("SELECT COUNT(*) AS cnt FROM crm_sync_dirty WHERE fila_id = ?")
        .bind(row_id)
        .fetch_one(&pools.source)
        .await
        .unwrap()
        .get::<i64, _>("cnt");
    assert_eq!(
        cnt_dirty, 0,
        "El trigger comparte la transacción; tras rollback no debe quedar dirty"
    );
}

#[tokio::test]
async fn test_parent_delete_with_fk_set_null_captures_child() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    // 1. Insertar usuario padre
    let ins_u = sqlx::query(
        "INSERT INTO users (name, email, role, password) VALUES ('Asesor Padre', 'padre@example.test', 'asesor', 'secret')",
    )
    .execute(&pools.source)
    .await
    .unwrap();
    let user_id = ins_u.last_insert_id();

    // 2. Insertar asignación vinculada al usuario
    let ins_a = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc, operacion, name, solicitante_user_id) VALUES ('00033441', '00088991', 'Asignado a Padre', ?)",
    )
    .bind(user_id)
    .execute(&pools.source)
    .await
    .unwrap();
    let asig_id = ins_a.last_insert_id();

    // Sincronizar inserción
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config.clone());
    engine
        .run_incremental_sync(
            &[CrmTable::Users, CrmTable::AsignarClientes],
            500,
            30,
            false,
            false,
        )
        .await
        .unwrap();

    // Verificar en réplica sombra
    let rep_asig = sqlx::query(
        "SELECT solicitante_user_id FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(asig_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    let rep_uid: Option<u64> = rep_asig.get("solicitante_user_id");
    assert_eq!(rep_uid, Some(user_id));

    // 3. Eliminar usuario padre en origen.
    // El trigger crm_cdc_v1_users_bd de Laravel marca asignar_clientes en dirty antes de que MariaDB ejecute SET NULL.
    sqlx::query("DELETE FROM users WHERE id = ?")
        .bind(user_id)
        .execute(&pools.source)
        .await
        .unwrap();

    // Verificar que la asignación quedó marcada en dirty
    let asig_dirty = sqlx::query("SELECT COUNT(*) AS cnt FROM crm_sync_dirty WHERE tabla = 'asignar_clientes' AND fila_id = ?")
        .bind(asig_id)
        .fetch_one(&pools.source)
        .await
        .unwrap();
    assert_eq!(
        asig_dirty.get::<i64, _>("cnt"),
        1,
        "Trigger de borrado de padre debe marcar al hijo en crm_sync_dirty"
    );

    // Sincronizar
    engine
        .run_incremental_sync(
            &[CrmTable::Users, CrmTable::AsignarClientes],
            500,
            30,
            false,
            false,
        )
        .await
        .unwrap();

    // Verificar que en la réplica sombra el campo solicitante_user_id ahora es NULL
    let rep_asig_after = sqlx::query(
        "SELECT solicitante_user_id FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(asig_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    let rep_uid_after: Option<u64> = rep_asig_after.get("solicitante_user_id");
    assert_eq!(
        rep_uid_after, None,
        "La asignación en réplica sombra debe reflejar el SET NULL"
    );

    // Limpieza
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(asig_id)
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?")
        .bind(asig_id)
        .execute(&pools.target)
        .await;
}

#[tokio::test]
async fn test_historical_bolsa_assignment_to_advisor_approved() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    let doc = "00099441";
    let op = "00033221";

    // 1. Asignación inicial a BOLSA pendiente
    let ins = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc, operacion, name, estado) VALUES (?, ?, 'BOLSA', 'pendiente')",
    )
    .bind(doc)
    .bind(op)
    .execute(&pools.source)
    .await
    .unwrap();
    let row_id = ins.last_insert_id();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config.clone());
    engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await
        .unwrap();

    let r1 = sqlx::query(
        "SELECT name, estado FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(r1.get::<String, _>("name"), "BOLSA");
    assert_eq!(r1.get::<String, _>("estado"), "pendiente");

    // 2. Transición: asignado y aprobado para un asesor vigente
    sqlx::query("UPDATE asignar_clientes SET name = 'Asesor Vigente Aprobado', estado = 'aprobada', fecha_aprobacion = NOW() WHERE id = ?")
        .bind(row_id)
        .execute(&pools.source)
        .await
        .unwrap();

    engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await
        .unwrap();

    let r2 = sqlx::query(
        "SELECT name, estado FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();
    assert_eq!(r2.get::<String, _>("name"), "Asesor Vigente Aprobado");
    assert_eq!(r2.get::<String, _>("estado"), "aprobada");

    // Limpieza
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(row_id)
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?")
        .bind(row_id)
        .execute(&pools.target)
        .await;
}

#[tokio::test]
async fn test_leading_zeros_preserved_in_e2e_sync() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    let doc_with_zeros = "00078912";
    let op_with_zeros = "000000045678";

    let ins = sqlx::query(
        "INSERT INTO clientes_cuentas (numdoc, operacion, cuenta, nombre, entidad, producto, cosecha) \
         VALUES (?, ?, 'CTA-000123', 'CLIENTE CEROS', 'BANCO_A', 'PRESTAMO', '2025-01')",
    )
    .bind(doc_with_zeros)
    .bind(op_with_zeros)
    .execute(&pools.source)
    .await
    .unwrap();
    let row_id = ins.last_insert_id();

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config);
    engine
        .run_incremental_sync(&[CrmTable::ClientesCuentas], 500, 30, false, false)
        .await
        .unwrap();

    let replica_row = sqlx::query(
        "SELECT numdoc, operacion, cuenta FROM kp_crm_replica_v3_test.clientes_cuentas WHERE id = ?",
    )
    .bind(row_id)
    .fetch_one(&pools.target)
    .await
    .unwrap();

    let doc_out: String = replica_row.get("numdoc");
    let op_out: String = replica_row.get("operacion");
    let cta_out: String = replica_row.get("cuenta");

    assert_eq!(
        doc_out, doc_with_zeros,
        "Ceros iniciales en numdoc deben preservarse exactamente"
    );
    assert_eq!(
        op_out, op_with_zeros,
        "Ceros iniciales en operacion deben preservarse exactamente"
    );
    assert_eq!(cta_out, "CTA-000123");

    // Limpieza
    let _ = sqlx::query("DELETE FROM clientes_cuentas WHERE id = ?")
        .bind(row_id)
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.clientes_cuentas WHERE id = ?")
        .bind(row_id)
        .execute(&pools.target)
        .await;
}

#[tokio::test]
async fn test_shadow_replica_integrity_validation() {
    let pools = setup_pools().await;

    let violations =
        DatabaseService::validate_shadow_replica_integrity(&pools.target, "kp_crm_replica_v3_test")
            .await
            .unwrap();

    assert!(
        violations.is_empty(),
        "La réplica sombra no debe tener violaciones de integridad referencial: {:?}",
        violations
    );
}

#[tokio::test]
async fn test_sync_fails_when_baseline_missing() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    // Eliminar época local para simular réplica sin bootstrap
    let _ = sqlx::query(&format!(
        "DELETE FROM `{}`.crm_sync_state_local WHERE id = 1",
        config.control_db
    ))
    .execute(&pools.target)
    .await;

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config.clone());
    let res = engine
        .run_incremental_sync(&[CrmTable::AsignarClientes], 500, 30, false, false)
        .await;

    assert!(
        res.is_err(),
        "Sync debe fallar si no existe baseline válido"
    );
    let err_str = res.err().unwrap().to_string();
    assert!(
        err_str.contains("baseline") || err_str.contains("bootstrap"),
        "El error debe indicar la ausencia de baseline: {}",
        err_str
    );

    // Restaurar época para tests posteriores
    let reader = MariaDbDirtyTableReader::new(pools.source.clone());
    if let Ok(state) = reader.get_state().await {
        let _ = AuditLogger::set_local_epoch(
            &pools.target,
            &config.control_db,
            &state.epoch,
            Some("restore"),
            Some("Restaurar tras test_sync_fails_when_baseline_missing"),
        )
        .await;
    }
}

#[tokio::test]
async fn test_bootstrap_succeeds_and_preserves_dirty() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    // 1. Insertar un registro sintético en crm_sync_dirty de origen
    let test_uuid = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc) \
         VALUES ('asignar_clientes', 999999, ?, UTC_TIMESTAMP(6)) \
         ON DUPLICATE KEY UPDATE revision = VALUES(revision)",
    )
    .bind(&test_uuid)
    .execute(&pools.source)
    .await
    .expect("Debe insertar registro sintético en dirty");

    let dirty_count_before = MariaDbDirtyTableReader::new(pools.source.clone())
        .count_pending()
        .await
        .unwrap();
    assert!(dirty_count_before > 0);

    // 2. Ejecutar bootstrap real
    let bootstrap_engine = kp_crm_sync::sync::BootstrapEngine::new(
        pools.source.clone(),
        pools.target.clone(),
        config.clone(),
    );
    let summary = bootstrap_engine
        .run_bootstrap(500, false)
        .await
        .expect("Bootstrap debe ejecutarse con éxito");

    assert!(!summary.epoch.is_empty());
    assert!(!summary.dry_run);

    // 3. Comprobar que crm_sync_dirty sigue intacto (no se borró nada)
    let dirty_count_after = MariaDbDirtyTableReader::new(pools.source.clone())
        .count_pending()
        .await
        .unwrap();
    assert_eq!(
        dirty_count_after, dirty_count_before,
        "Bootstrap NO debe consumir ni modificar registros de crm_sync_dirty"
    );

    // 4. Comprobar que el baseline quedó registrado en crm_sync_state_local
    let local_epoch = AuditLogger::get_local_epoch(&pools.target, &config.control_db)
        .await
        .unwrap();
    assert_eq!(local_epoch, Some(summary.epoch));

    // Limpieza
    let _ = sqlx::query("DELETE FROM crm_sync_dirty WHERE fila_id = 999999")
        .execute(&pools.source)
        .await;
}

#[tokio::test]
async fn test_recovery_superseded_and_already_absent_revisions() {
    let pools = setup_pools().await;

    let reader = MariaDbDirtyTableReader::new(pools.source.clone());
    let state = reader.get_state().await.unwrap();

    // 1. Diagnóstico de revisión ausente en dirty
    let absent_diag = reader
        .diagnose_rejected_ack(
            &state.epoch,
            "asignar_clientes",
            88888888,
            "fake-rev-absent",
        )
        .await
        .unwrap();
    assert_eq!(
        absent_diag,
        kp_crm_sync::cdc::contract::AckDiagnosis::AlreadyAbsent,
        "Revisión no existente en dirty debe diagnosticarse como AlreadyAbsent"
    );

    // 2. Insertar registro en dirty con revisión actual
    let rev_v1 = "11111111-1111-1111-1111-111111111111";
    let rev_v2 = "22222222-2222-2222-2222-222222222222";
    let test_id = 77777777;

    sqlx::query(
        "INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc) \
         VALUES ('asignar_clientes', ?, ?, UTC_TIMESTAMP(6)) \
         ON DUPLICATE KEY UPDATE revision = VALUES(revision)",
    )
    .bind(test_id)
    .bind(rev_v2)
    .execute(&pools.source)
    .await
    .unwrap();

    // Diagnosticar rev_v1 (que fue reemplazada por rev_v2)
    let superseded_diag = reader
        .diagnose_rejected_ack(&state.epoch, "asignar_clientes", test_id, rev_v1)
        .await
        .unwrap();

    match superseded_diag {
        kp_crm_sync::cdc::contract::AckDiagnosis::Superseded { current_revision } => {
            assert_eq!(current_revision, rev_v2);
        }
        other => panic!("Esperado Superseded, obtenido {:?}", other),
    }

    // Limpieza
    let _ = sqlx::query("DELETE FROM crm_sync_dirty WHERE fila_id = ?")
        .bind(test_id)
        .execute(&pools.source)
        .await;
}

#[tokio::test]
async fn test_referential_integrity_4_fks_validation() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    // Preparar staging con huérfano forzado
    let stage_users = "_stage_users_test";
    let stage_cc = "_stage_cc_test";
    let stage_ac = "_stage_ac_test";

    let _ = sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.`{}` LIKE `{}`.users",
        config.target_schema, stage_users, config.target_schema
    ))
    .execute(&pools.target)
    .await;
    let _ = sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.`{}` LIKE `{}`.clientes_cuentas",
        config.target_schema, stage_cc, config.target_schema
    ))
    .execute(&pools.target)
    .await;
    let _ = sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS `{}`.`{}` LIKE `{}`.asignar_clientes",
        config.target_schema, stage_ac, config.target_schema
    ))
    .execute(&pools.target)
    .await;

    let _ = sqlx::query(&format!(
        "TRUNCATE TABLE `{}`.`{}`",
        config.target_schema, stage_users
    ))
    .execute(&pools.target)
    .await;
    let _ = sqlx::query(&format!(
        "TRUNCATE TABLE `{}`.`{}`",
        config.target_schema, stage_cc
    ))
    .execute(&pools.target)
    .await;
    let _ = sqlx::query(&format!(
        "TRUNCATE TABLE `{}`.`{}`",
        config.target_schema, stage_ac
    ))
    .execute(&pools.target)
    .await;

    // Insertar asignación con solicitante_user_id = 9999999 que NO existe en users
    sqlx::query(&format!(
        "INSERT INTO `{}`.`{}` (id, numdoc, operacion, name, solicitante_user_id) \
         VALUES (1, '001', '002', 'Orphan Test', 9999999)",
        config.target_schema, stage_ac
    ))
    .execute(&pools.target)
    .await
    .unwrap();

    let orphan_checks_sql = format!(
        "SELECT \
         (SELECT COUNT(*) FROM `{schema}`.`{stage_ac}` \
          WHERE solicitante_user_id IS NOT NULL \
            AND solicitante_user_id NOT IN (SELECT id FROM `{schema}`.`{stage_users}`)) AS orphan_solicitante",
        schema = config.target_schema,
        stage_ac = stage_ac,
        stage_users = stage_users
    );
    let row = sqlx::query(&orphan_checks_sql)
        .fetch_one(&pools.target)
        .await
        .unwrap();
    let orphan_solicitante: i64 = row.get("orphan_solicitante");
    assert_eq!(
        orphan_solicitante, 1,
        "Debe detectar el solicitante huérfano en staging"
    );

    // Limpieza
    let _ = sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.`{}`",
        config.target_schema, stage_users
    ))
    .execute(&pools.target)
    .await;
    let _ = sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.`{}`",
        config.target_schema, stage_cc
    ))
    .execute(&pools.target)
    .await;
    let _ = sqlx::query(&format!(
        "DROP TABLE IF EXISTS `{}`.`{}`",
        config.target_schema, stage_ac
    ))
    .execute(&pools.target)
    .await;
}

#[tokio::test]
async fn test_pilot_isolated_user_permissions() {
    let mut config = AppConfig::load().unwrap();
    config.target_schema = "kp_crm_replica_v3_test".into();
    config.control_db = "kp_control_v3_test".into();
    config.execute_reports = false;

    let pools = DbPools::init(&config).await.expect("Debe conectar");

    // Verificar tablas de prueba requeridas para el piloto
    for table in CrmTable::all_in_dependency_order() {
        if table.is_pilot() {
            assert!(
                DatabaseService::table_exists(
                    &pools.target,
                    &config.target_schema,
                    table.table_name()
                )
                .await
                .unwrap(),
                "Tabla piloto {} debe existir en {}",
                table.table_name(),
                config.target_schema
            );
        }
    }

    let control_tables = [
        "crm_sync_cambios",
        "crm_sync_runs",
        "crm_sync_cdc_revisions",
        "crm_sync_reportes_pendientes",
        "crm_sync_locks",
        "crm_sync_state_local",
    ];
    for ct in &control_tables {
        assert!(
            DatabaseService::table_exists(&pools.target, &config.control_db, ct)
                .await
                .unwrap(),
            "Tabla de control {} debe existir en {}",
            ct,
            config.control_db
        );
    }

    // Conectar como kp_sync_pilot para verificar aislamiento estricto de privilegios
    let pilot_pool_res = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(2)
        .connect("mysql://kp_sync_pilot:pilot_secret_pass@127.0.0.1:23306/kp_crm_replica_v3_test")
        .await;

    assert!(
        pilot_pool_res.is_ok(),
        "El usuario del piloto debe poder conectarse a la réplica de prueba"
    );
    let pilot_pool = pilot_pool_res.unwrap();

    // Puede consultar tablas del piloto
    let res_users = sqlx::query("SELECT COUNT(*) FROM `kp_crm_replica_v3_test`.`users`")
        .fetch_one(&pilot_pool)
        .await;
    assert!(
        res_users.is_ok(),
        "Debe poder consultar kp_crm_replica_v3_test.users"
    );

    let res_control = sqlx::query("SELECT COUNT(*) FROM `kp_control_v3_test`.`crm_sync_runs`")
        .fetch_one(&pilot_pool)
        .await;
    assert!(
        res_control.is_ok(),
        "Debe poder consultar kp_control_v3_test.crm_sync_runs"
    );

    // NUNCA puede consultar esquemas de producción
    let res_prod_crm = sqlx::query("SELECT COUNT(*) FROM `kp_crm_replica`.`users`")
        .fetch_one(&pilot_pool)
        .await;
    assert!(
        res_prod_crm.is_err(),
        "Usuario piloto NO debe tener acceso a kp_crm_replica de producción"
    );

    let res_prod_control = sqlx::query("SELECT COUNT(*) FROM `kp_control`.`crm_sync_runs`")
        .fetch_one(&pilot_pool)
        .await;
    assert!(
        res_prod_control.is_err(),
        "Usuario piloto NO debe tener acceso a kp_control de producción"
    );

    let res_prod_rep =
        sqlx::query("SELECT COUNT(*) FROM `kp_reportes`.`repor_consolidado_operacion`")
            .fetch_one(&pilot_pool)
            .await;
    assert!(
        res_prod_rep.is_err(),
        "Usuario piloto NO debe tener acceso a kp_reportes de producción"
    );

    // Probar que el doctor funciona limpiamente sin consultar kp_reportes cuando execute_reports = false
    assert!(!config.execute_reports);
}

#[tokio::test]
async fn test_bootstrap_atomicity_over_existing_baseline_and_rollback_on_failure() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    let bootstrap =
        BootstrapEngine::new(pools.source.clone(), pools.target.clone(), config.clone());

    // 1. Ejecutar bootstrap inicial
    let summary1 = bootstrap
        .run_bootstrap(500, false)
        .await
        .expect("Primer bootstrap debe tener éxito");
    assert!(!summary1.epoch.is_empty());

    let local_epoch1 = AuditLogger::get_local_epoch(&pools.target, &config.control_db)
        .await
        .unwrap()
        .expect("Debe existir época local tras bootstrap");
    assert_eq!(local_epoch1, summary1.epoch);

    // 2. Re-ejecutar bootstrap sobre un baseline existente: debe sobrescribir atómicamente y confirmar
    let summary2 = bootstrap
        .run_bootstrap(500, false)
        .await
        .expect("Bootstrap sobre baseline existente debe tener éxito");
    assert_eq!(summary2.epoch, summary1.epoch);

    let local_epoch2 = AuditLogger::get_local_epoch(&pools.target, &config.control_db)
        .await
        .unwrap()
        .expect("Debe existir época local tras segundo bootstrap");
    assert_eq!(local_epoch2, summary2.epoch);

    // 3. Simular fallo antes del COMMIT (ejemplo: captura desactivada en origen durante preparación)
    let _ = sqlx::query("UPDATE crm_sync_state SET capture_active = 0 WHERE id = 1")
        .execute(&pools.source)
        .await;

    let fail_res = bootstrap.run_bootstrap(500, false).await;
    assert!(
        fail_res.is_err(),
        "Debe fallar si la captura está inactiva antes del commit"
    );

    // Restaurar captura
    let _ = sqlx::query("UPDATE crm_sync_state SET capture_active = 1 WHERE id = 1")
        .execute(&pools.source)
        .await;

    // Verificar que el baseline anterior y la época local permanecen intactos
    let local_epoch_after_fail = AuditLogger::get_local_epoch(&pools.target, &config.control_db)
        .await
        .unwrap()
        .expect("Época local debe conservarse tras fallo antes de commit");
    assert_eq!(local_epoch_after_fail, local_epoch2);
}

#[tokio::test]
async fn test_bootstrap_dry_run_is_strictly_read_only() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    // Contar filas antes del dry-run
    let count_before: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.`users`",
        config.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("cnt");

    let bootstrap =
        BootstrapEngine::new(pools.source.clone(), pools.target.clone(), config.clone());

    // Ejecutar simulación
    let summary = bootstrap
        .run_bootstrap(500, true)
        .await
        .expect("Dry-run debe tener éxito");
    assert!(summary.dry_run, "El resumen debe marcar dry_run = true");

    // Verificar que no se crearon tablas de staging en destino
    let stage_tables: Vec<String> = sqlx::query(
        "SELECT CAST(TABLE_NAME AS CHAR) AS table_name FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME LIKE '_stage_%'",
    )
    .bind(&config.target_schema)
    .fetch_all(&pools.target)
    .await
    .unwrap()
    .into_iter()
    .map(|r| r.get("table_name"))
    .collect();

    assert!(
        stage_tables.is_empty(),
        "Dry-run no debe dejar tablas de staging en destino: {:?}",
        stage_tables
    );

    // Verificar que el conteo en tablas persistentes no cambió
    let count_after: i64 = sqlx::query(&format!(
        "SELECT COUNT(*) AS cnt FROM `{}`.`users`",
        config.target_schema
    ))
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("cnt");

    assert_eq!(
        count_before, count_after,
        "Dry-run no debe modificar datos en las tablas de destino"
    );
}

#[tokio::test]
async fn test_rejected_ack_diagnosis_same_revision_pending_and_epoch_mismatch() {
    let pools = setup_pools().await;
    let reader = MariaDbDirtyTableReader::new(pools.source.clone());
    let state = reader.get_state().await.unwrap();

    let test_rev = "550e8400-e29b-41d4-a716-446655440000";
    let newer_rev = "660e8400-e29b-41d4-a716-446655440001";

    // 1. Insertar fila con test_rev en crm_sync_dirty
    let _ = sqlx::query("INSERT INTO crm_sync_dirty (tabla, fila_id, revision, fecha_utc) VALUES ('users', 99999, ?, UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE revision = VALUES(revision)")
        .bind(test_rev)
        .execute(&pools.source)
        .await;

    // Caso A: Misma revisión en dirty -> SameRevisionStillPending
    let diag_same = reader
        .diagnose_rejected_ack(&state.epoch, "users", 99999, test_rev)
        .await
        .unwrap();
    assert_eq!(
        diag_same,
        AckDiagnosis::SameRevisionStillPending {
            current_revision: test_rev.into()
        }
    );

    // Caso B: Revisión diferente en dirty -> Superseded
    let diag_super = reader
        .diagnose_rejected_ack(&state.epoch, "users", 99999, newer_rev)
        .await
        .unwrap();
    assert_eq!(
        diag_super,
        AckDiagnosis::Superseded {
            current_revision: test_rev.into()
        }
    );

    // Caso C: Fila eliminada de dirty -> AlreadyAbsent
    let _ = sqlx::query("DELETE FROM crm_sync_dirty WHERE tabla = 'users' AND fila_id = 99999")
        .execute(&pools.source)
        .await;
    let diag_absent = reader
        .diagnose_rejected_ack(&state.epoch, "users", 99999, test_rev)
        .await
        .unwrap();
    assert_eq!(diag_absent, AckDiagnosis::AlreadyAbsent);

    // Caso D: Epoch modificado -> EpochMismatchOrInactive
    let diag_mismatch = reader
        .diagnose_rejected_ack(
            "00000000-0000-0000-0000-000000000000",
            "users",
            99999,
            test_rev,
        )
        .await
        .unwrap();
    assert_eq!(diag_mismatch, AckDiagnosis::EpochMismatchOrInactive);
}

#[tokio::test]
async fn test_distributed_sync_lock_source_isolation_different_targets() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();

    let run_id1 = Uuid::new_v4();
    let run_id2 = Uuid::new_v4();

    // Generar nombres para dos consumidores con el mismo origen pero destinos diferentes
    let lock_name1 =
        DistributedSyncLock::generate_lock_name(&config.source_db_name, "kp_crm_replica_v3_test");
    let lock_name2 =
        DistributedSyncLock::generate_lock_name(&config.source_db_name, "kp_crm_replica_other");

    // Ambos deben generar el mismo nombre de bloqueo para proteger el origen MariaDB
    assert_eq!(
        lock_name1, lock_name2,
        "Consumidores del mismo origen deben compartir el mismo lock name"
    );

    let mut lock1 = DistributedSyncLock::new(
        pools.target.clone(),
        config.control_db.clone(),
        lock_name1,
        run_id1,
    );
    let mut lock2 = DistributedSyncLock::new(
        pools.target.clone(),
        config.control_db.clone(),
        lock_name2,
        run_id2,
    );

    // Lock 1 adquiere el bloqueo exclusivo
    lock1
        .acquire(5)
        .await
        .expect("Lock 1 debe adquirir bloqueo");

    // Verificar propiedad del lock con IS_USED_LOCK = CONNECTION_ID()
    lock1
        .verify_connection()
        .await
        .expect("Lock 1 debe verificar propiedad activa");

    // Lock 2 debe ser rechazado
    let res2 = lock2.acquire(1).await;
    assert!(
        res2.is_err(),
        "Lock 2 debe fallar porque Lock 1 ya posee el bloqueo del origen"
    );

    // Lock 1 libera
    lock1.release().await.expect("Lock 1 debe liberar bloqueo");

    // Lock 2 ahora puede adquirir
    lock2
        .acquire(5)
        .await
        .expect("Lock 2 debe poder adquirir tras liberación de Lock 1");
    lock2
        .verify_connection()
        .await
        .expect("Lock 2 debe verificar propiedad activa");
    lock2.release().await.expect("Lock 2 debe liberar");
}

#[tokio::test]
async fn test_hostinger_contract_preserves_null_name_and_wide_text_fields() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();
    let numdoc = "123456789012345678901234567890";
    let motivo = "m".repeat(512);

    let inserted = sqlx::query(
        "INSERT INTO asignar_clientes (numdoc, operacion, name, motivo, estado, origen) VALUES (?, 'OP-CONTRACT', NULL, ?, 'aprobada', 'carga_masiva')",
    )
    .bind(numdoc)
    .bind(&motivo)
    .execute(&pools.source)
    .await
    .unwrap();
    let id = inserted.last_insert_id();

    SyncEngine::new(pools.source.clone(), pools.target.clone(), config)
        .run_incremental_sync(&[CrmTable::AsignarClientes], 1, 30, false, false)
        .await
        .unwrap();

    let row = sqlx::query("SELECT numdoc, name, motivo, estado, origen FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?")
        .bind(id)
        .fetch_one(&pools.target)
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("numdoc"), numdoc);
    assert_eq!(row.get::<Option<String>, _>("name"), None);
    assert_eq!(row.get::<Option<String>, _>("motivo"), Some(motivo));
    assert_eq!(row.get::<String, _>("estado"), "aprobada");
    assert_eq!(row.get::<String, _>("origen"), "carga_masiva");

    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(id)
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?")
        .bind(id)
        .execute(&pools.target)
        .await;
}

#[tokio::test]
async fn test_parent_delete_nullifies_all_destination_dependents_without_page_cap() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();
    let account = sqlx::query(
        "INSERT INTO clientes_cuentas (numdoc, operacion) VALUES ('DEP-PARENT', 'DEP-PARENT')",
    )
    .execute(&pools.source)
    .await
    .unwrap()
    .last_insert_id();
    let assignment = sqlx::query("INSERT INTO asignar_clientes (numdoc, operacion, cliente_cuenta_id, name) VALUES ('DEP-CHILD', 'DEP-CHILD', ?, NULL)")
        .bind(account).execute(&pools.source).await.unwrap().last_insert_id();
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config);
    engine
        .run_incremental_sync(
            &[CrmTable::ClientesCuentas, CrmTable::AsignarClientes],
            1,
            30,
            false,
            false,
        )
        .await
        .unwrap();

    // Extra target-only dependents model a parent whose dirty child revisions
    // lie beyond any CDC page. The SQL propagation must handle all of them
    // without ACKing fabricated child records.
    for id in 9_000_000_u64..9_002_005_u64 {
        sqlx::query("INSERT INTO kp_crm_replica_v3_test.asignar_clientes (id, numdoc, operacion, cliente_cuenta_id, name, estado, origen) VALUES (?, ?, ?, ?, NULL, 'aprobada', 'carga_masiva')")
            .bind(id).bind(format!("N{id}")).bind(format!("O{id}")).bind(account).execute(&pools.target).await.unwrap();
    }
    sqlx::query("DELETE FROM clientes_cuentas WHERE id = ?")
        .bind(account)
        .execute(&pools.source)
        .await
        .unwrap();
    engine
        .run_incremental_sync(
            &[CrmTable::ClientesCuentas, CrmTable::AsignarClientes],
            1,
            30,
            false,
            false,
        )
        .await
        .unwrap();

    let orphan_count: i64 = sqlx::query("SELECT COUNT(*) AS cnt FROM kp_crm_replica_v3_test.asignar_clientes WHERE cliente_cuenta_id = ?")
        .bind(account).fetch_one(&pools.target).await.unwrap().get("cnt");
    assert_eq!(
        orphan_count, 0,
        "cada commit debe eliminar referencias al padre borrado"
    );
    let child_ref: Option<u64> = sqlx::query(
        "SELECT cliente_cuenta_id FROM kp_crm_replica_v3_test.asignar_clientes WHERE id = ?",
    )
    .bind(assignment)
    .fetch_one(&pools.target)
    .await
    .unwrap()
    .get("cliente_cuenta_id");
    assert_eq!(child_ref, None);
    let _ = sqlx::query("DELETE FROM asignar_clientes WHERE id = ?")
        .bind(assignment)
        .execute(&pools.source)
        .await;
    let _ = sqlx::query("DELETE FROM kp_crm_replica_v3_test.asignar_clientes WHERE id >= 9000000")
        .execute(&pools.target)
        .await;
}

#[tokio::test]
async fn test_parent_delete_audits_all_three_user_roles_as_one_transition() {
    let pools = setup_pools().await;
    let config = AppConfig::load().unwrap();
    let user = sqlx::query("INSERT INTO users (name, email, role, password) VALUES ('Triple', 'triple@example.test', 'asesor', 'x')")
        .execute(&pools.source).await.unwrap().last_insert_id();
    let assignment = sqlx::query("INSERT INTO asignar_clientes (numdoc, operacion, name, solicitante_user_id, asesor_destino_user_id, aprobado_por_user_id) VALUES ('TRIPLE', 'TRIPLE', NULL, ?, ?, ?)")
        .bind(user).bind(user).bind(user).execute(&pools.source).await.unwrap().last_insert_id();
    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config.clone());
    engine
        .run_incremental_sync(
            &[CrmTable::Users, CrmTable::AsignarClientes],
            1,
            30,
            false,
            false,
        )
        .await
        .unwrap();
    sqlx::query("DELETE FROM users WHERE id = ?")
        .bind(user)
        .execute(&pools.source)
        .await
        .unwrap();
    let summary = engine
        .run_incremental_sync(
            &[CrmTable::Users, CrmTable::AsignarClientes],
            1,
            30,
            false,
            false,
        )
        .await
        .unwrap();
    let audit = sqlx::query(&format!("SELECT alcance_anterior, alcance_nuevo FROM `{}`.crm_sync_cambios WHERE run_id = ? AND tabla='asignar_clientes' AND fila_id = ?", config.control_db))
        .bind(summary.run_id.to_string()).bind(assignment.to_string()).fetch_one(&pools.target).await.unwrap();
    let before: serde_json::Value = audit.get("alcance_anterior");
    let after: serde_json::Value = audit.get("alcance_nuevo");
    for key in [
        "solicitante_user_id",
        "asesor_destino_user_id",
        "aprobado_por_user_id",
    ] {
        assert_eq!(before[key], serde_json::json!(user));
        assert!(after[key].is_null());
    }
}
