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
| Vistas productivas | Reemplazaba las 3 vistas con versiones simplificadas sin `kp_gold`/`kpinvest_konnexia` | Vistas productivas reales adaptadas fielmente desde `SHOW CREATE VIEW` en `sql/migrations/03_rust_prod_03_views_prod.sql` (periodo dinámico `America/Lima`, `SITUACION` real sin `NULL` constante en `vw_data_operativa_kp`, preservando todos los campos, alias y consumidores de `kp_gold` y `kpinvest_konnexia`) |
| Exportador Excel | No existía exportador `.xlsx` real | Exportador streaming de memoria constante (`rust_xlsxwriter 0.106`, `add_worksheet_with_constant_memory`) con resolución dinámica de `FECHA_COMPRA` desde `clientes_cuentas`, `DEPARTAMENTO` y `MEJOR_GESTION_<MES_ANTERIOR>`. Benchmark medido 238,712 × 51: **4,952 KB (~4.84 MB) `VmHWM`**, **9.03 s**, archivo 37.0 MB |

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

# 2. RUST-PROD-03 Asignaciones V2 (aditivo, INSERT IGNORE sin sobrescribir metas modificadas)
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/02_asignaciones_v2_schema_and_views.sql
# 3. Vistas productivas adaptadas desde SHOW CREATE VIEW real (periodo dinámico America/Lima + SITUACION real)
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/03_rust_prod_03_views_prod.sql
/opt/kp-crm-sync-rust/kp-crm-sync asignaciones-v2 --dry-run --periodo 202612
/opt/kp-crm-sync-rust/kp-crm-sync export-asignacion --periodo 202612 --output "/tmp/ASIGNACION DICIEMBRE 2026.xlsx"

sudo systemctl start kp-crm-sync-rust.timer
```

---

## 4. Cierre de Pendientes Productivos (PR #3)

1. **Vistas productivas reales** (`sql/migrations/03_rust_prod_03_views_prod.sql`): adaptadas directamente desde `SHOW CREATE VIEW` real de `MySQL 8.0.46`, preservando todas las columnas, alias, joins (`kp_gold.search_direcciones`, `kpinvest_konnexia.rpt_gestiones_telefonos`, `promesas_pago`, `promesa_operaciones`, `asignaciones_cuentas_apertura`) y filtros (`T_CANAL = 'KP INVEST'`). Sustituye `202612` fijo por el periodo dinámico de `America/Lima` y corrige `NULL AS SITUACION` en `vw_data_operativa_kp`.
2. **Clasificación efectiva de `SITUACION` y `MC`**: `classify_effective_situacion` evalúa en orden de prioridad: (1) pagos históricos (`VIENEN PAGANDO` / `DEJARON DE PAGAR EN <ESTADO_PAGO>`), (2) promesas aprobadas incumplidas `< periodo` (`INCUMPLIDO <MES><YY>`, excluyendo promesas futuras), (3) `MEJOR_REACCION`, (4) `SITUACION` existente no vacía, y (5) `SIN GESTION` / `SG` únicamente cuando ninguna regla previa aplica.
3. **Compatibilidad física exacta con `kp_reportes.asignaciones`**: eliminadas las referencias a columnas inexistentes (`FECHA_COMPRA`, `DPTO`, `MEJOR_GESTION_MES`, `FECHA_ULTIMO_PAGO`). `excel_exporter.rs` resuelve `FECHA_COMPRA` dinámicamente desde `{replica_schema}.clientes_cuentas.fecha_compra`, usa `DEPARTAMENTO` y detecta la columna física `MEJOR_GESTION_<MES_ANTERIOR>` vía `information_schema.COLUMNS`.
4. **Taxonomía real `CANAL` / `T_CANAL`**: `JUDICIAL` (`Alfredo Takach`, `Susana Alvarado`) -> `CANAL='INTERNO', T_CANAL='JUDICIAL', META=0.00`; `OUT` (`ESCALL`, `BKC`, `JyC`) -> `CANAL='EXTERNO', T_CANAL='OUT'`; asesores internos -> `CANAL='INTERNO', T_CANAL='KP INVEST'`.
5. **Recálculo incremental de metas integrado**: `ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period` invoca automáticamente `AsignacionesV2Generator::recalculate_metas_for_groups` para los grupos anterior y nuevo registrados en `asignaciones_log_gestores` tras aplicar cambios (`apply && actualizados > 0`).
6. **Protección de metas y nómina oficial**: `sql/migrations/02_asignaciones_v2_schema_and_views.sql` usa `INSERT IGNORE` (nunca sobrescribe metas comerciales modificadas) y precarga los 10 asesores internos elegibles confirmados (`Akemy Flores`, `Cecilia Castañeda`, `David Reyes`, `Laura Salazar`, `Lupe Basurto`, `Manuel Moron`, `Maria Luisa Mora`, `Silvia Saravia`, `Vanessa Ruiz`, `Yuliana Pisfil`) + 3 empresas `OUT` (`ESCALL`, `BKC`, `JyC`).
7. **Benchmark real de exportador Excel (238,712 filas × 51 columnas)**: `rust_xlsxwriter 0.106` con `add_worksheet_with_constant_memory()` verificado en Linux x86_64 `--release` con **4,952 KB (~4.84 MB) de peak RSS (`VmHWM`)**, **9,026 ms** y archivo `.xlsx` válido de **38,791,628 bytes**.

### Reversión
```bash
sudo systemctl stop kp-crm-sync-rust.timer
sudo cp /opt/kp-crm-sync-rust/kp-crm-sync.bak.prev /opt/kp-crm-sync-rust/kp-crm-sync
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_control -e "UPDATE crm_sync_state_local SET manifest_sha256 = '148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f' WHERE id = 1;"
sudo systemctl start kp-crm-sync-rust.timer
```

---

## 4. Cierre de Pendientes Productivos (PR #3)

1. **Vistas productivas reales** (`sql/migrations/03_rust_prod_03_views_prod.sql`): adaptadas directamente desde `SHOW CREATE VIEW` real de `MySQL 8.0.46`, preservando todas las columnas, alias, joins (`kp_gold.search_direcciones`, `kpinvest_konnexia.rpt_gestiones_telefonos`, `promesas_pago`, `promesa_operaciones`, `asignaciones_cuentas_apertura`) y filtros (`T_CANAL = 'KP INVEST'`). Sustituye `202612` fijo por el periodo dinámico de `America/Lima` y corrige `NULL AS SITUACION` en `vw_data_operativa_kp`.
2. **Clasificación efectiva de `SITUACION` y `MC`**: `classify_effective_situacion` evalúa en orden de prioridad: (1) pagos históricos (`VIENEN PAGANDO` / `DEJARON DE PAGAR EN <ESTADO_PAGO>`), (2) promesas aprobadas incumplidas `< periodo` (`INCUMPLIDO <MES><YY>`, excluyendo promesas futuras), (3) `MEJOR_REACCION`, (4) `SITUACION` existente no vacía, y (5) `SIN GESTION` / `SG` únicamente cuando ninguna regla previa aplica.
3. **Compatibilidad física exacta con `kp_reportes.asignaciones`**: eliminadas las referencias a columnas inexistentes (`FECHA_COMPRA`, `DPTO`, `MEJOR_GESTION_MES`, `FECHA_ULTIMO_PAGO`). `excel_exporter.rs` resuelve `FECHA_COMPRA` dinámicamente desde `{replica_schema}.clientes_cuentas.fecha_compra`, usa `DEPARTAMENTO` y detecta la columna física `MEJOR_GESTION_<MES_ANTERIOR>` vía `information_schema.COLUMNS`.
4. **Taxonomía real `CANAL` / `T_CANAL`**: `JUDICIAL` (`Alfredo Takach`, `Susana Alvarado`) -> `CANAL='INTERNO', T_CANAL='JUDICIAL', META=0.00`; `OUT` (`ESCALL`, `BKC`, `JyC`) -> `CANAL='EXTERNO', T_CANAL='OUT'`; asesores internos -> `CANAL='INTERNO', T_CANAL='KP INVEST'`.
5. **Recálculo incremental de metas integrado**: `ReportExecutor::refresh_nuevo_gestor_incremental_with_active_period` invoca automáticamente `AsignacionesV2Generator::recalculate_metas_for_groups` para los grupos anterior y nuevo registrados en `asignaciones_log_gestores` tras aplicar cambios (`apply && actualizados > 0`).
6. **Protección de metas y nómina oficial**: `sql/migrations/02_asignaciones_v2_schema_and_views.sql` usa `INSERT IGNORE` (nunca sobrescribe metas comerciales modificadas) y precarga los 10 asesores internos elegibles confirmados (`Akemy Flores`, `Cecilia Castañeda`, `David Reyes`, `Laura Salazar`, `Lupe Basurto`, `Manuel Moron`, `Maria Luisa Mora`, `Silvia Saravia`, `Vanessa Ruiz`, `Yuliana Pisfil`) + 3 empresas `OUT` (`ESCALL`, `BKC`, `JyC`).
7. **Benchmark real de exportador Excel (238,712 filas × 51 columnas)**: `rust_xlsxwriter 0.106` con `add_worksheet_with_constant_memory()` verificado en Linux x86_64 `--release` con **4,952 KB (~4.84 MB) de peak RSS (`VmHWM`)**, **9,026 ms** y archivo `.xlsx` válido de **38,791,628 bytes**.
