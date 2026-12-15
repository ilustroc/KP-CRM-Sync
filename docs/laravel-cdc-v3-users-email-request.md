# Solicitud de Implementación para el Repositorio Laravel (`ilustroc/kpinvest-crm-app`)

**Destinatario**: Agente / Mantenedor del repositorio `ilustroc/kpinvest-crm-app` (Hostinger MariaDB `u480021566_kpinvest_bd`).
**Referencia Rust**: `ilustroc/KP-CRM-Sync` — **RUST-PROD-02 / RUST-PROD-03**.
**Restricción**: El repositorio `KP-CRM-Sync` no modifica Laravel directamente; esta solicitud detalla el cambio exacto requerido en origen para habilitar `users.email` de forma coordinada.

---

## 1. Cambios requeridos en `kpinvest-crm-app`

1. **Contrato de columnas (`manifest-v3.json` compartido)**:
   - Incorporar `users.email`:
     ```json
     "email": {
       "source": "varchar(255) NOT NULL",
       "replica": "varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL"
     }
     ```
   - Retirar exclusivamente `"email"` de `excluded_columns.users`.
   - Mantener estrictamente excluidos: `users.email_verified_at`, `users.password`, `users.remember_token` y `notifications.data`.
   - Total de columnas autorizadas: **195** (antes 194).
   - Hash SHA-256 esperado del manifiesto:
     `65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c`
     (anterior: `148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f`).

2. **Instalador CDC v3 (`php artisan crm:cdc-v3 install`) y Trigger `crm_cdc_v3_users_au`**:
   - Actualizar el trigger `AFTER UPDATE ON users` para incluir `OR NOT (BINARY OLD.\`email\` <=> BINARY NEW.\`email\`)`:
     ```sql
     DROP TRIGGER IF EXISTS `crm_cdc_v3_users_au`;
     DELIMITER $$
     CREATE TRIGGER `crm_cdc_v3_users_au` AFTER UPDATE ON `users` FOR EACH ROW BEGIN
         IF NOT (BINARY OLD.id <=> BINARY NEW.id) THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
         SELECT 'users', 'uint', CAST(OLD.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
         ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
         IF NOT (BINARY OLD.`id` <=> BINARY NEW.`id`)
             OR NOT (BINARY OLD.`name` <=> BINARY NEW.`name`)
             OR NOT (BINARY OLD.`email` <=> BINARY NEW.`email`)
             OR NOT (BINARY OLD.`role` <=> BINARY NEW.`role`)
             OR NOT (BINARY OLD.`supervisor_id` <=> BINARY NEW.`supervisor_id`)
             OR NOT (BINARY OLD.`active` <=> BINARY NEW.`active`)
             OR NOT (BINARY OLD.`created_at` <=> BINARY NEW.`created_at`)
             OR NOT (BINARY OLD.`updated_at` <=> BINARY NEW.`updated_at`)
         THEN INSERT INTO crm_sync_dirty_v3 (tabla, tipo_clave, fila_id, revision, fecha_utc)
         SELECT 'users', 'uint', CAST(NEW.id AS CHAR CHARACTER SET utf8mb4), UUID(), UTC_TIMESTAMP(6)
         ON DUPLICATE KEY UPDATE fila_id = VALUES(fila_id), revision = VALUES(revision), fecha_utc = VALUES(fecha_utc); END IF;
     END$$
     DELIMITER ;
     ```
   - Actualizar `crm_sync_state_v3.manifest_sha256` **SIN rotar `epoch`** (mantiene el baseline existente de 1,383,203 registros sin requerir re-bootstrap):
     ```sql
     UPDATE `crm_sync_state_v3`
     SET `manifest_sha256` = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c'
     WHERE `id` = 1;
     ```

---

## 2. Pruebas obligatorias en Laravel

1. Instalación limpia de `crm:cdc-v3 install` verifica `manifest_sha256 = 65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c` y 48 triggers activos.
2. Reinstalación idempotente conserva `epoch` existente cuando corresponde y recrea `crm_cdc_v3_users_au` con `email`.
3. `UPDATE users SET email = ...` inserta revisión en `crm_sync_dirty_v3`.
4. `UPDATE users SET password = ..., remember_token = ..., email_verified_at = ...` (sin cambiar columnas autorizadas) **NO** genera revisión en `crm_sync_dirty_v3`.

---

## 3. Despliegue coordinado (Hostinger + DigitalOcean) y reversión

- **NO actualizar `crm_sync_state_v3.manifest_sha256` mientras el binario Rust anterior siga ejecutándose**.
- Secuencia coordinada:
  1. En VPS DigitalOcean: detener `kp-crm-sync-rust.timer` y confirmar que `kp-crm-sync-rust.service` no tiene ejecución activa (`systemctl is-active`).
  2. En Hostinger: actualizar trigger `crm_cdc_v3_users_au` y `crm_sync_state_v3.manifest_sha256`.
  3. En VPS: aplicar `sql/migrations/01_rust_prod_02_users_email.sql`, actualizar `kp_control_crm_sync.crm_sync_state_local.manifest_sha256`, instalar nuevo binario Rust (`e39cbfbf0198565174ead7d7564b22515d7a2738`, artefacto `16906288832`, SHA-256 `31920a0cae7bfa959d4f226c807545f496184a536d4aab0339211230f422fb63`), ejecutar `doctor` y `backfill-users-email --apply`, y reactivar `kp-crm-sync-rust.timer`.

---

## Consultas de Preflight de Solo Lectura en Hostinger (`u480021566_kpinvest_bd`)

El agente responsable de `ilustroc/kpinvest-crm-app` debe ejecutar estas consultas de **solo lectura** antes de versionar y aplicar el cambio del contrato CDC en Hostinger:

```sql
-- 1. Verificar epoch vigente (esperado: 37a5d412-edcb-11f1-a104-0c05f7c7fda1) y manifest actual (148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f)
SELECT * FROM u480021566_kpinvest_bd.crm_sync_meta;

-- 2. Verificar estructura real de users.email en Hostinger
SHOW COLUMNS FROM u480021566_kpinvest_bd.users LIKE 'email';

-- 3. Verificar triggers CDC instalados actualmente sobre `users` (confirmar que capturan UPDATE de `email` sin tocar password/remember_token)
SHOW TRIGGERS FROM u480021566_kpinvest_bd LIKE 'users';

-- 4. Verificar permisos del usuario de replicación CDC en Hostinger
SHOW GRANTS FOR CURRENT_USER();
```
- **Reversión**: detener timer en VPS, restaurar binario anterior y `manifest_sha256` anterior (`148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f`) en Hostinger y VPS, y restaurar `crm_cdc_v3_users_au` sin `email`.
