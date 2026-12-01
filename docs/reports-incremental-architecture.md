# KP CRM Sync V3 — Arquitectura de Reportes Incrementales (`NUEVO_GESTOR`)

## 1. Propósito y Alcance

La arquitectura de reportes incrementales (`RUST-REPORT-01` .. `RUST-REPORT-03`) actualiza incrementalmente el campo `NUEVO_GESTOR` en `asignaciones` a partir de los cambios persistidos en `crm_sync_cambios` tras la replicación CDC-16 de 16 tablas, sin escanear la cartera completa en rutas incrementales normales ni modificar `GESTOR_ASIGNADO`, `ACUM_PAGO`, `DEUDA_CAPITAL`, `FLG_CUENTAS` ni periodos históricos.

Esta implementación convive de forma completamente aislada respecto a:
- Python V2.1 y sus temporizadores/scripts (`deploy/scripts/rollback-to-python.sh` permite reactivar `kp-crm-sync.timer` en cualquier momento).
- El repositorio Laravel `kpinvest-crm-app`.
- El entorno piloto de reportes aislado `kp_reportes_v16_test` (con `KP_SYNC_EXECUTE_REPORTS=false` por defecto).

---

## 2. Esquema y Procedimientos SQL Normalizados (`sql/reports_v16/`)

1. **`sql/reports_v16/01_lab_reports_schema.sql`**
   - Crea `kp_reportes_v16_test.asignaciones`, la tabla de exclusiones mensual sintética y `kp_reportes_v16_test.asignaciones_log_gestores`.
   - Mantiene el índice compuesto `idx_asig_periodo_doc_ent_cos` (`PERIODO`, `DOCUMENTO`, `ENTIDAD`, `COSECHA`) para evitar escaneos completos (`ALL`) durante la actualización incremental.
2. **`sql/reports_v16/02_sp_refresh_nuevo_gestor_lab.sql`**
   - Versión de laboratorio normalizada de `sp_refresh_nuevo_gestor(IN p_periodo INT, IN p_aplicar TINYINT)` con periodo dinámico (`America/Lima`), tabla de exclusiones dinámica (`asignaciones_excluidas_<YYYYMM>`), bloqueo de periodos históricos y aplicación de cambios válidos aunque existan excepciones.
3. **`sql/reports_v16/03_sp_refresh_nuevo_gestor_incremental.sql`**
   - Procedimiento incremental independiente **`sp_refresh_nuevo_gestor_incremental(IN p_periodo INT, IN p_aplicar TINYINT, IN p_run_id CHAR(36), IN p_grupos_json LONGTEXT)`** (sin año ni mes fijo).
   - Determina automáticamente el periodo activo en `America/Lima` (`UTC-5`) cuando `p_periodo` es `NULL` y bloquea cualquier modificación sobre periodos históricos (`p_periodo < v_periodo_actual`).
   - Resuelve dinámicamente la tabla de exclusiones mensual `asignaciones_excluidas_<YYYYMM>` verificando su existencia en `information_schema.TABLES` y consultándola con `PREPARE`/`EXECUTE`.
   - Verifica publicación del periodo en `asignaciones` (`WHERE PERIODO = p_periodo LIMIT 1`).
   - Toma el bloqueo cooperativo `GET_LOCK('kp_reportes_asignaciones_carga', 0)` antes de calcular/aplicar y lo libera con `RELEASE_LOCK(...)`.
   - Utiliza uniones dirigidas (`STRAIGHT_JOIN` + `FORCE INDEX`) desde `ng_inc_grupos` y `ng_inc_cambios` y separa `ng_inc_reporte` (`CREATE TEMPORARY TABLE` + `INSERT INTO`) para evitar escaneos de cartera y error `1137` de MySQL 8.0.
   - Cuando `p_aplicar = 1` y existen excepciones, **aplica transaccionalmente los cambios válidos (`ACTUALIZAR GESTOR`)** y devuelve `EXCEPCIONES_JSON` para persistencia y reintento.
4. **`sql/reports_v16/04_lab_reports_grants.sql`** y **`sql/reports_v16/05_vps_reports_grants.sql`**
   - `04_lab_reports_grants.sql`: usuario de laboratorio Docker/CI.
   - `05_vps_reports_grants.sql`: usuario VPS restringido a `'127.0.0.1'` y `'localhost'`, sin `@'%'`, sin contraseñas fijas, con `SELECT` sobre `asignaciones_excluidas_<YYYYMM>`, `UPDATE (NUEVO_GESTOR)` en `asignaciones`, `INSERT` en `asignaciones_log_gestores` y `EXECUTE` sobre `sp_refresh_nuevo_gestor_incremental`.

---

## 3. Resolución Incremental, Periodo Lima y Resiliencia (`src/reports/`)

### 3.1 Periodo Activo `America/Lima` y Protección Histórica (`src/reports/period.rs`, `src/config.rs`)

- `PeriodManager::current_period_lima()` y `PeriodManager::period_lima_for_utc()` determinan dinámicamente el periodo `YYYYMM` en `America/Lima` (`UTC-5` todo el año, sin fechas fijas).
- Si `KP_SYNC_PERIODO_ACTIVO` y `KP_SYNC_ENABLED_PERIODS` no se especifican, `AppConfig::load()` utiliza automáticamente `[current_period_lima()]`.
- Tanto Rust (`PeriodManager::is_historical`) como `sp_refresh_nuevo_gestor_incremental` rechazan cualquier modificación cuando `periodo < active_period_lima`.
- Si al producirse el cambio de mes (por ejemplo `YYYYMM` -> mes siguiente) el nuevo periodo todavía no está publicado en `asignaciones` o aún no existe `asignaciones_excluidas_<YYYYMM>`, `ReportExecutor::is_current_period_published()` detecta la ausencia antes de recuperar o alterar tareas y preserva íntegra la cola sin modificar periodos anteriores.

### 3.2 Resolución de Clientes y Excepciones (`src/reports/incremental.rs`, `src/reports/queue.rs`, `src/reports/executor.rs`)

- `IncrementalReportResolver` extrae imágenes `alcance_anterior` y `alcance_nuevo` de `crm_sync_cambios` (`users`, `clientes_cuentas`, `asignar_clientes`) en modo estricto: cualquier error de decodificación SQL/JSON o formato inválido detiene el lote (`ReportError::InvalidAuditScope`) sin marcar tareas como `completed`.
- **Diferencia de alcance en excepciones respecto al procedimiento completo**:
  - `sp_refresh_nuevo_gestor` evalúa excepciones sobre toda la cartera del periodo.
  - `sp_refresh_nuevo_gestor_incremental` evalúa excepciones (`SIN CUENTA EN CRM`, `REVISAR CUENTAS`, `REVISAR OPERACIONES`, `REVISAR ASIGNACION`, `EXCLUIR`, `REINCORPORAR`, `ACTUALIZAR EXCLUSION`) exclusivamente sobre los grupos afectados (`ng_inc_grupos`).
- **Persistencia de excepciones para revisión y reintento**:
  - Cuando el procedimiento incremental aplica cambios válidos con `EXCEPCIONES > 0`, `ReportQueue::mark_batch_deferred_with_exceptions()` persiste el detalle JSON en `crm_sync_reportes_pendientes.metadatos_alcance` (`estado = 'deferred'`, `completed_at_utc = NULL`).
  - `ReportQueue::fetch_pending_incremental()` reintenta tareas `deferred` sin descartarlas por `intentos < 5`, garantizando cero pérdida de tareas pendientes hasta que las excepciones se resuelvan y el lote pase a `completed`.
- En modo `--dry-run`, `process_pending_reports_incremental` no ejecuta `recover_stale_in_progress` ni modifica estados en `crm_sync_reportes_pendientes`.

### 3.3 Operación Cada 5 Minutos en `systemd` sin Solapamiento (`deploy/systemd/`)

- `deploy/systemd/kp-crm-sync-v3.timer` programa ejecución cada **5 minutos** (`OnCalendar=*:0/5`).
- `deploy/systemd/kp-crm-sync-v3.service` ejecuta `kp-crm-sync sync --apply --run-reports` bajo `Type=oneshot`, `flock -E 0 -n /run/kp-crm-sync/kp-crm-sync-v3.lock` y `DistributedSyncLock`, evitando todo solapamiento entre corridas del temporizador o ejecuciones manuales.
- Python V2.1 (`kp-crm-sync.timer`) permanece intacto y disponible mediante [`deploy/scripts/rollback-to-python.sh`](../deploy/scripts/rollback-to-python.sh).

---

## 4. Pruebas y Verificación en Laboratorio

- **Pruebas unitarias** (`src/reports/period.rs`, `tests/unit_tests.rs`):
  - `test_period_lima_boundary_dec_2026_to_jan_2027`: valida límite UTC/Lima entre `2026-12-31 23:59:59` (`202612`) y `2027-01-01 00:00:00` (`202701`).
  - `rust16_pilot_v16_reports_config_guards`, `rust16_report_resolver_extracts_insert_update_delete_before_after_images`, `rust16_report_resolver_rejects_invalid_audit_scope`.
- **Pruebas de integración y transición** (`tests/reports_incremental_tests.rs`):
  - `report_01_equivalence_full_vs_incremental_crud_and_rules` y `report_02_exclusions_and_exceptions_equivalence` (equivalencia con aplicación parcial válida y persistencia `deferred` de excepciones).
  - `report_03_shared_lock_recovery_idempotency_and_no_full_cartera_scan`, `report_04_dry_run_preserves_queue_and_stale_tasks`, `report_05_invalid_audit_scope_stops_batch_without_completing`, `report_06_pilot_v16_cli_guards_and_vps_grants`.
  - `report_07_transition_dec_2026_to_jan_2027_and_unpublished_queue_preservation`: valida el cambio `202612 -> 202701` (`America/Lima`), preservación de cola con `202701` aún no publicado sin modificar `202612`, tabla dinámica `asignaciones_excluidas_202701`, bloqueo de modificación histórica sobre `202612` y reintentos `deferred` sin pérdida de tareas.

---

## 5. Rollback Seguro

Para revertir hacia Python V2.1 en el VPS sin pérdida de réplica:

```bash
bash deploy/scripts/rollback-to-python.sh
```

Y para revertir únicamente los artefactos de reportes piloto en MySQL:

```sql
DROP DATABASE IF EXISTS kp_reportes_v16_test;
DROP USER IF EXISTS 'kp_sync_reports_v16'@'127.0.0.1';
DROP USER IF EXISTS 'kp_sync_reports_v16'@'localhost';
```
