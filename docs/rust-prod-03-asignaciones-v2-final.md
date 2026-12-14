# RUST-PROD-03 — ASIGNACIONES V2 DEFINITIVA

## 1. Matriz de Incompatibilidades Corregidas (Auditoría PR #1 -> RUST-PROD-03)

| Área | Incompatibilidad previa (PR #1) | Corrección definitiva (RUST-PROD-03) |
|---|---|---|
| `asignaciones_metas` | Se usaba como almacenamiento de distribución individual y ejecutaba `DELETE` sobre el periodo | Preservada intacta como configuración comercial; la distribución individual usa `asignaciones_metas_distribucion` |
| `asignaciones_cuentas_apertura` | Asumía `cliente_cuenta_id` / `documento` y reconstruía periodos publicados | Usa esquema productivo exacto `(periodo, cuenta_id)` PK y `(periodo, reporte_id, cuenta_id, numdoc, operacion)`; preserva periodos ya publicados |
| `asignaciones_pagos_historicos` | Asumía columnas `periodo_asignacion`, `anio_pago`, `monto_pagado` | Usa esquema productivo exacto `(PERIODO, REPORTE_ID, PERIODO_PAGO, MONTO)` con PK `(PERIODO, REPORTE_ID, PERIODO_PAGO)` |
| `asignaciones_catalogo_mc` | Asumía columna autoincremental `id` inexistente | Usa PK productiva `SITUACION VARCHAR(100)` sin `id` |
| Modelo de metas | Usaba `CANAL` y S/ 38,000 hardcodeado con objetivos repetidos por empresa | Modelo canónico basado en `T_CANAL` en `asignaciones_metas_reglas` (`COSECHA_KEY` generada `STORED` para unicidad con `NULL`): `KP INVEST` = S/ 36,000 por asesor (sin agrupar por cosecha), `JUDICIAL` = 0.00, `OUT` = 29 cosechas compartidas (S/ 146,678 por empresa; S/ 440,034 entre ESCALL/BKC/JyC) |
| Resolución de gestores en apertura | Usaba `MAX(gestor_nombre)` alfabético | Usa `ROW_NUMBER() OVER (... ORDER BY fecha_solicitud DESC, id DESC)` sin multiplicar filas ni capital |
| Vinculación de pagos | `DISTINCT(reporte_id, pago_id)` por `numdoc` e incluía mes vigente | Tabla auditable `asignaciones_pagos_vinculados` con PK `(PERIODO, PAGO_ID)`; nunca deduplica por campos comerciales iguales; excluye mes vigente de apertura; separa `VINCULADO`, `AMBIGUO`, `SIN_CORRESPONDENCIA` y `CARTERA_EXCLUIDA` |
| `ESTADO_PAGO` | Usaba `CON PAGO HISTORICO` / `CON PAGO EN PERIODO` / `SIN PAGOS` | Nomenclatura comercial oficial: `SINPAGOS`, `2019..2025`, `ENE26..NOV26` (con `SET` para setiembre) |
| `SITUACION` y `MC` | Dejaba `SITUACION` vacía y catálogo incompleto | Vacío/NULL -> `SITUACION = 'SIN GESTION'`, `MC = 'SG'`; matriz completa de 5 categorías distinguiendo `CLIENTE_CORTA_LA_LLAMADA` (`CD-`) de `CORTAN_LLAMADA` (`NC`); tipificaciones desconocidas registradas en `asignaciones_tipificaciones_desconocidas` |
| Vistas productivas | Reemplazaba las 3 vistas con versiones simplificadas sin `kp_gold`/`kpinvest_konnexia` | Retirado el `CREATE OR REPLACE VIEW` destructivo de la migración productiva; plantilla de parche no destructivo en `sql/migrations/03_rust_prod_03_views_patch_template.sql` |
| Exportador Excel | No existía exportador `.xlsx` real | Exportador real streaming `kp-crm-sync export-asignacion` con `rust_xlsxwriter` (51 columnas exactas para 202612, fechas reales `DD/MM/YYYY`, texto en documentos/celulares, autofiltro, encabezados inmovilizados) |

---

## 2. Diccionario de Datos Canónico (`kp_reportes`)

- **`asignaciones_metas_reglas`**: `ID`, `PERIODO`, `T_CANAL` (`KP INVEST`/`OUT`/`JUDICIAL`), `COSECHA` (`NULL` permitido), `COSECHA_KEY` (`GENERATED STORED`), `ALCANCE` (`POR_ASESOR`/`POR_EMPRESA_COSECHA`/`TODO_CANAL`), `META`, `ACTIVO`, `CREATED_AT`, `UPDATED_AT`. `UNIQUE (PERIODO, T_CANAL, COSECHA_KEY)`.
- **`asignaciones_asesores_elegibles`**: `ID`, `PERIODO`, `T_CANAL` (`KP INVEST`/`OUT`), `GESTOR`, `ACTIVO`. `UNIQUE (PERIODO, T_CANAL, GESTOR)`.
- **`asignaciones_metas_distribucion`**: `PERIODO`, `REPORTE_ID` (`PK`), `T_CANAL`, `NUEVO_GESTOR`, `COSECHA`, `CAPITAL_CLIENTE`, `CAPITAL_TOTAL_GRUPO`, `META_GRUPO`, `META_ASIGNADA`, `ES_META_CERO`, `MOTIVO_META_CERO`.
- **`asignaciones_pagos_vinculados`**: `PERIODO`, `PAGO_ID` (`PK`), `REPORTE_ID`, `PERIODO_PAGO`, `FECHA_PAGO`, `MONTO`, `ESTADO_VINCULO` (`VINCULADO`/`AMBIGUO`/`SIN_CORRESPONDENCIA`/`CARTERA_EXCLUIDA`), `DETALLE`.
- **`asignaciones_tipificaciones_desconocidas`**: `PERIODO`, `TIPIFICACION` (`PK`), `OCURRENCIAS`.
- **Tablas productivas preservadas intactas**: `asignaciones`, `asignaciones_cuentas_apertura`, `asignaciones_pagos_historicos`, `asignaciones_metas`, `asignaciones_metas_objetivos`, `asignaciones_catalogo_mc`, `asignaciones_excluidas_<YYYYMM>`.

---

## 3. Comandos de Preflight, Despliegue y Reversión (VPS)

### Preflight obligatorio (solo lectura)
```bash
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf -N -B -e "
SHOW CREATE TABLE kp_reportes.asignaciones\G
SHOW CREATE TABLE kp_reportes.asignaciones_cuentas_apertura\G
SHOW CREATE TABLE kp_reportes.asignaciones_pagos_historicos\G
SHOW CREATE TABLE kp_reportes.asignaciones_metas\G
SHOW CREATE TABLE kp_reportes.asignaciones_catalogo_mc\G
SHOW CREATE VIEW kp_reportes.vw_asignaciones_actualizadas\G
SHOW CREATE VIEW kp_reportes.vw_asignaciones_control_actualizacion\G
SHOW CREATE VIEW kp_reportes.vw_data_operativa_kp\G
"
```

### Despliegue (solo previa autorización operativa)
```bash
sudo systemctl stop kp-crm-sync-rust.timer
sudo cp /opt/kp-crm-sync-rust/kp-crm-sync /opt/kp-crm-sync-rust/kp-crm-sync.bak.prev
sudo install -m 0755 kp-crm-sync /opt/kp-crm-sync-rust/kp-crm-sync

# 1. RUST-PROD-02 (coordinado con Hostinger/Laravel)
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_crm_replica < sql/migrations/01_rust_prod_02_users_email.sql
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_control -e "UPDATE crm_sync_state_local SET manifest_sha256 = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c' WHERE id = 1;"
/opt/kp-crm-sync-rust/kp-crm-sync doctor
/opt/kp-crm-sync-rust/kp-crm-sync backfill-users-email --dry-run
/opt/kp-crm-sync-rust/kp-crm-sync backfill-users-email --apply --batch-size 500

# 2. RUST-PROD-03 Asignaciones V2 (aditivo, sin sobreescribir vistas)
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/02_asignaciones_v2_schema_and_views.sql
/opt/kp-crm-sync-rust/kp-crm-sync asignaciones-v2 --dry-run --periodo 202612
/opt/kp-crm-sync-rust/kp-crm-sync export-asignacion --periodo 202612 --output "/tmp/ASIGNACION DICIEMBRE 2026.xlsx"

sudo systemctl start kp-crm-sync-rust.timer
```

### Reversión
```bash
sudo systemctl stop kp-crm-sync-rust.timer
sudo cp /opt/kp-crm-sync-rust/kp-crm-sync.bak.prev /opt/kp-crm-sync-rust/kp-crm-sync
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_control -e "UPDATE crm_sync_state_local SET manifest_sha256 = '148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f' WHERE id = 1;"
sudo systemctl start kp-crm-sync-rust.timer
```
