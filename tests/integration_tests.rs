#![allow(unused_imports)]

use kp_crm_sync::audit::AuditLogger;
use kp_crm_sync::cdc::consumer::MariaDbDirtyTableReader;
use kp_crm_sync::cdc::contract::{AckStatus, CdcAction, CdcRecord, CdcSourceReader};
use kp_crm_sync::config::AppConfig;
use kp_crm_sync::database::{DatabaseService, DbPools};
use kp_crm_sync::domain::table::CrmTable;
use kp_crm_sync::error::CdcError;
use kp_crm_sync::reconciliation::ReconciliationEngine;
use kp_crm_sync::reports::{PeriodManager, ReportExecutor, ReportQueue};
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

    let run_id_1 = Uuid::new_v4();
    let run_id_2 = Uuid::new_v4();

    let mut lock_1 = DistributedSyncLock::new(pools.target.clone(), run_id_1);
    let mut lock_2 = DistributedSyncLock::new(pools.target.clone(), run_id_2);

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

    let engine = SyncEngine::new(pools.source.clone(), pools.target.clone(), config);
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
