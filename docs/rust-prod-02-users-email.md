# RUST-PROD-02 — Incorporación de `users.email` al Contrato CDC-16 v3

## 1. Resumen del cambio de contrato

- **Tabla**: `users` (`CRM Hostinger.users.email` -> `VPS kp_crm_replica.users.email`).
- **Columnas autorizadas totales**: **195** (antes 194 en las 16 tablas).
- **Columnas que permanecen estrictamente excluidas**:
  - `users.email_verified_at`
  - `users.password`
  - `users.remember_token`
  - `notifications.data`
- **Definición en réplica**: `varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL` con índice no único `users_email_idx (email)`.
  - Se define `DEFAULT NULL` para permitir migración no destructiva sobre filas existentes sin generar correos ficticios y tolerar valores `NULL` si el origen los admitiera.
  - El índice no es `UNIQUE` en réplica para evitar colisiones transitorias ante intercambios de correo en lotes incrementales.
- **Nuevo `manifest_sha256` (`sql/contracts/manifest-v3.json`)**:
  - Anterior: `148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f`
  - Nuevo: `65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c`
- **Privacidad**: El motor de backfill y sincronización nunca imprime direcciones de correo completas en logs, métricas ni reportes; solo registra contadores agregados y dispone de `DatabaseRow::mask_email`.

---

## 2. Solicitud de cambio para el repositorio Laravel / Origen Hostinger (NO aplicado desde este repo)

De acuerdo con las reglas del proyecto, este repositorio **no modifica** `kpinvest-crm-app` ni la base de origen. El responsable de Laravel/Hostinger debe aplicar los siguientes dos ajustes en el instalador CDC v3 (`php artisan crm:cdc-v3 install`) o mediante SQL coordinado en la ventana de despliegue:

1. **Actualizar el trigger `crm_cdc_v3_users_au` en MariaDB origen** para incluir `OLD.email <=> NEW.email` en la detección de cambios:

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

2. **Actualizar el hash del manifiesto en `crm_sync_state_v3` sin rotar `epoch`** (mantiene el baseline actual de 1.38M filas sin re-bootstrap):

```sql
UPDATE `crm_sync_state_v3`
SET `manifest_sha256` = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c'
WHERE `id` = 1;
```

---

## 3. Procedimiento de actualización controlada (VPS, sin reconstruir réplica)

1. Pausar temporalmente el timer (previa autorización operativa):
   ```bash
   sudo systemctl stop kp-crm-sync-rust.timer
   ```
2. Aplicar la migración no destructiva en MySQL VPS (`kp_crm_replica`):
   ```bash
   mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_crm_replica < sql/migrations/01_rust_prod_02_users_email.sql
   ```
3. Coordinar con el equipo Laravel/Hostinger la actualización del trigger `crm_cdc_v3_users_au` y `crm_sync_state_v3.manifest_sha256` (sección 2), y alinear `kp_control.crm_sync_state_local`:
   ```sql
   UPDATE `kp_control`.`crm_sync_state_local`
   SET `manifest_sha256` = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c',
       `notes` = 'RUST-PROD-02: users.email incorporado al contrato CDC-16 (195 cols)'
   WHERE `id` = 1;
   ```
4. Instalar el nuevo binario verificado en `/opt/kp-crm-sync-rust/kp-crm-sync` (respaldando el binario previo).
5. Validar el contrato en modo solo lectura:
   ```bash
   /opt/kp-crm-sync-rust/kp-crm-sync doctor
   /opt/kp-crm-sync-rust/kp-crm-sync backfill-users-email --dry-run
   ```
6. Ejecutar la carga inicial idempotente de correos (vinculando por `id` original):
   ```bash
   /opt/kp-crm-sync-rust/kp-crm-sync backfill-users-email --apply --batch-size 500
   ```
7. Verificar reconciliación exacta de `users`:
   ```bash
   /opt/kp-crm-sync-rust/kp-crm-sync reconcile --tables users --dry-run
   ```
8. Reactivar el timer:
   ```bash
   sudo systemctl start kp-crm-sync-rust.timer
   ```

---

## 4. Procedimiento de reversión

1. Detener el timer (`sudo systemctl stop kp-crm-sync-rust.timer`).
2. Restaurar el binario anterior (`326d2b6d5ad2cca7fb38a7b542117deead7ca9cd`).
3. Revertir `manifest_sha256` a `148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f` tanto en `crm_sync_state_v3` (origen) como en `kp_control.crm_sync_state_local` (VPS), y restaurar el trigger `crm_cdc_v3_users_au` sin `email`.
4. Si se desea retirar la columna física en réplica:
   ```bash
   mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_crm_replica < sql/migrations/01_rust_prod_02_users_email_rollback.sql
   ```
5. Ejecutar `doctor` y reactivar `kp-crm-sync-rust.timer`.
