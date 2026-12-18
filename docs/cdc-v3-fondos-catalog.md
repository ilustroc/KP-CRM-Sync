# KP-CRM-Sync — Integración CDC v3 de `fondos` y `cosechas_fondos`

## 1. Resumen del Contrato CDC v3 Actualizado

- **Tablas autorizadas**: **18** (antes 16): se incorporan `fondos` (padre, `dependency_order = 16`) y `cosechas_fondos` (hija, `dependency_order = 17`).
- **Columnas autorizadas**: **211** (antes 195; +9 columnas de `fondos`, +7 columnas de `cosechas_fondos`).
- **Relaciones FK**: **17** (antes 16): se agrega `cosechas_fondos_fondo_id_foreign` (`cosechas_fondos.fondo_id -> fondos.id`, `ON UPDATE CASCADE`, `ON DELETE RESTRICT`).
- **Triggers CDC v3 en origen**: **54** (antes 48; +6 triggers `crm_cdc_v3_fondos_{ai,au,bd}` y `crm_cdc_v3_cosechas_fondos_{ai,au,bd}`; `crm_cdc_v3_fondos_au` propaga `ON UPDATE CASCADE` a `cosechas_fondos` si cambiase `fondos.id`).
- **Manifest SHA-256**:
  - Anterior: `65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c`
  - Nuevo: `31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4`
- **Compatibilidad `kp_reportes`**: `asignaciones_cosechas_fechas` (incluida su columna `FONDO` en VPS) y todas las vistas existentes permanecen intactas.
- **Compatibilidad `SchemaV3Audit` / `verify_replica_v3_schema`**: las tablas en `kp_crm_replica` se crean con `PRIMARY KEY (id)` y claves secundarias no-únicas (`KEY`), sin índices `UNIQUE` secundarios.

---

## 2. Plan Exacto de Despliegue (Solo con Autorización Explícita)

> **NO** actualizar `crm_sync_state_v3.manifest_sha256` en Hostinger mientras el binario Rust anterior siga activo.

### Paso 1 — VPS DigitalOcean: detener sincronización
```bash
sudo systemctl stop kp-crm-sync-rust.timer
systemctl is-active kp-crm-sync-rust.service || true
```

### Paso 2 — Origen Hostinger (`u480021566_kpinvest_bd`): preflight + triggers + encolado inicial
```bash
# 2.1 Verificar que la migración Laravel ya creó fondos y cosechas_fondos
mysql -h 127.0.0.1 -P 13306 -u <SOURCE_USER> -p u480021566_kpinvest_bd -e "
SHOW TABLES LIKE '%fondos%';
SELECT COUNT(*) AS fondos FROM fondos;
SELECT COUNT(*) AS cosechas_fondos FROM cosechas_fondos;
SELECT * FROM crm_sync_state_v3;
"

# 2.2 Instalar los 6 triggers, actualizar crm_sync_ack_batch_v3 (allowlist 18 tablas),
#     encolar filas iniciales en crm_sync_dirty_v3 y actualizar manifest_sha256 SIN rotar epoch
mysql -h 127.0.0.1 -P 13306 -u <SOURCE_USER> -p u480021566_kpinvest_bd \
  < sql/contracts/crm_sync_ack_batch_v3.sql
mysql -h 127.0.0.1 -P 13306 -u <SOURCE_USER> -p u480021566_kpinvest_bd \
  < sql/migrations/07_cdc_v3_fondos_catalog_source_triggers.sql

# 2.3 (En el repo Laravel kpinvest-crm-app): sincronizar resources/sql/cdc/manifest-v3.json
#     con el mismo hash 31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4
```

### Paso 3 — VPS DigitalOcean (`kp_crm_replica` y `kp_control_crm_sync`): tablas réplica + estado local
```bash
# 3.1 Crear kp_crm_replica.fondos y kp_crm_replica.cosechas_fondos (idempotente)
mysql kp_crm_replica < sql/migrations/07_cdc_v3_fondos_catalog_replica.sql

# 3.2 Actualizar manifest_sha256 local SIN rotar epoch
mysql kp_control_crm_sync -e "
UPDATE crm_sync_state_local
SET manifest_sha256 = '31eac98663967d289558205aa2f605f9611804fbb84be8b2c8be7a936ba7a2a4'
WHERE id = 1;
"
```

### Paso 4 — VPS DigitalOcean: instalar binario Linux release, validar y reactivar
```bash
# 4.1 Respaldar binario anterior e instalar el nuevo verificando SHA-256
sudo cp /usr/local/bin/kp-crm-sync /usr/local/bin/kp-crm-sync.bak.$(date +%F_%H%M)
sha256sum -c kp-crm-sync.sha256
sudo install -m 0755 kp-crm-sync /usr/local/bin/kp-crm-sync

# 4.2 Verificar salud de esquema/contrato (doctor) y ejecutar primera corrida incremental
sudo -u kp-sync /usr/local/bin/kp-crm-sync doctor
sudo systemctl start kp-crm-sync-rust.service
sudo journalctl -u kp-crm-sync-rust.service -n 50 --no-pager

# 4.3 Verificar filas replicadas en kp_crm_replica
mysql kp_crm_replica -e "SELECT COUNT(*) AS fondos FROM fondos; SELECT COUNT(*) AS cosechas_fondos FROM cosechas_fondos;"

# 4.4 Reactivar timer
sudo systemctl start kp-crm-sync-rust.timer
```

---

## 3. Plan de Rollback

```bash
# 1. Detener timer en VPS
sudo systemctl stop kp-crm-sync-rust.timer

# 2. Revertir triggers y manifest_sha256 en Hostinger
mysql -h 127.0.0.1 -P 13306 -u <SOURCE_USER> -p u480021566_kpinvest_bd \
  < sql/migrations/07_cdc_v3_fondos_catalog_rollback.sql

# 3. Revertir manifest_sha256 en VPS y restaurar binario anterior
mysql kp_control_crm_sync -e "
UPDATE crm_sync_state_local
SET manifest_sha256 = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c'
WHERE id = 1;
"
sudo cp /usr/local/bin/kp-crm-sync.bak.<TIMESTAMP> /usr/local/bin/kp-crm-sync

# 4. Reactivar timer
sudo systemctl start kp-crm-sync-rust.timer
```
