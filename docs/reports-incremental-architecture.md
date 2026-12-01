# KP CRM Sync V3 — Arquitectura de Reportes Incrementales (`NUEVO_GESTOR`)

## 1. Propósito y Alcance

La fase **RUST-REPORT-01** implementa la actualización incremental del campo `NUEVO_GESTOR` en `asignaciones` utilizando los cambios persistidos en `crm_sync_cambios` tras la replicación CDC-16 de 16 tablas, sin escanear la cartera completa en rutas incrementales normales ni modificar `GESTOR_ASIGNADO`, `ACUM_PAGO`, `DEUDA_CAPITAL`, `FLG_CUENTAS` ni periodos históricos.

Esta implementación convive de forma completamente aislada respecto a:
- Python V2.1 y sus procedimientos existentes (`docker/target-init/03_kp_reportes.sql`, `sql/reports/01_kp_reportes_schema.sql`).
- El repositorio Laravel `kpinvest-crm-app`.
- El entorno de producción y el VPS piloto actual (`KP_SYNC_EXECUTE_REPORTS=false` por defecto).

Todos los esquemas, tablas y procedimientos de prueba de esta fase residen exclusivamente en el esquema sintético de laboratorio `kp_reportes_v16_test`.

---

## 2. Esquema Sintético y Procedimientos SQL (`sql/reports_v16/`)

1. **`sql/reports_v16/01_lab_reports_schema.sql`**
   - Crea `kp_reportes_v16_test.asignaciones`, `kp_reportes_v16_test.asignaciones_excluidas_202612` y `kp_reportes_v16_test.asignaciones_log_gestores`.
   - Mantiene el índice compuesto `idx_asig_periodo_doc_ent_cos` (`PERIODO`, `DOCUMENTO`, `ENTIDAD`, `COSECHA`) para evitar escaneos completos (`ALL`) durante la actualización incremental.
2. **`sql/reports_v16/02_sp_refresh_nuevo_gestor_202612_lab.sql`**
   - Versión de laboratorio de `sp_refresh_nuevo_gestor_202612(IN p_periodo INT, IN p_aplicar TINYINT(1))` tomada como especificación funcional de referencia para pruebas de equivalencia.
3. **`sql/reports_v16/03_sp_refresh_nuevo_gestor_incremental_202612.sql`**
   - Procedimiento incremental independiente: `sp_refresh_nuevo_gestor_incremental_202612(IN p_periodo INT, IN p_aplicar TINYINT(1), IN p_run_id VARCHAR(64), IN p_grupos_json JSON)`.
   - Recibe únicamente el conjunto deduplicado de grupos afectados (`DOCUMENTO`, `ENTIDAD`, `COSECHA`) serializado en `p_grupos_json`.
   - Toma el bloqueo cooperativo `GET_LOCK('kp_reportes_asignaciones_carga', 0)` antes de calcular/aplicar y lo libera de forma determinista con `RELEASE_LOCK(...)`.
   - Separa la creación e inserción de la tabla temporal `ng_inc_reporte` (`CREATE TEMPORARY TABLE` + `INSERT INTO`) para evitar el error `1137 Can't reopen table` de MySQL 8.0 en uniones múltiples.
   - Devuelve una fila resumen con `PERIODO` y contadores de actualización/excepciones para que Rust la consuma de forma robusta con `.fetch_all(pool)`.
4. **`sql/reports_v16/04_lab_reports_grants.sql`**
   - Define el usuario de privilegios mínimos `kp_sync_reports_v16` y otorga acceso restringido al esquema `kp_reportes_v16_test` y `EXECUTE` sobre los procedimientos de laboratorio.

---

## 3. Resolución Incremental en Rust (`src/reports/`)

### 3.1 Resolución de Clientes y Grupos Afectados (`src/reports/incremental.rs`)

`IncrementalReportResolver` inspecciona `crm_sync_cambios` para los `run_id` pendientes y resuelve el conjunto exacto de clientes/grupos afectados sin consultar el universo completo de cartera:

- **Tablas fuente observadas**: `users`, `clientes_cuentas` y `asignar_clientes`.
- **Operaciones cubiertas**: `INSERT`, `UPDATE` y `DELETE`, extrayendo tanto la imagen anterior (`alcance_anterior`) como la imagen posterior (`alcance_nuevo`) mediante `collect_scope_references_from_changes`.
  - En `UPDATE` o reasignación (`DELETE` / cambio de gestor o documento/operación), tanto los alcances previos como los nuevos se resuelven para garantizar que cuentas desvinculadas pasen a `'SIN ASIGNAR'` o a excepción cuando corresponda.
- **Resolución a `AffectedClientGroup` (`DOCUMENTO`, `ENTIDAD`, `COSECHA`)**:
  - `resolve_affected_groups_for_runs` cruza las referencias extraídas contra la réplica objetivo (`clientes_cuentas`, `asignar_clientes`, `users`) y `kp_reportes_v16_test.asignaciones` usando filtros indexados por clave primaria, `numdoc`, `operacion` y `(DOCUMENTO, ENTIDAD, COSECHA)`.
  - Recalcula **todas** las cuentas de cada grupo `DOCUMENTO + ENTIDAD + COSECHA` afectado, conservando reglas de negocio exactas:
    - Normalización de espacios duros (`0xC2A0` -> `' '`), `TRIM`, `NULLIF` y fallback `'SIN ASIGNAR'`.
    - Exclusiones de gestores operativos no activos (`Cancelados`, `Consorcio De Abogados Del Perú`, `Recupera Asociados`) y `asignaciones_excluidas_202612`.
    - Cálculo de `coincidencias = COUNT(*) OVER (PARTITION BY numdoc, operacion)`, desempate determinista por `ROW_NUMBER()`, estado `'MULTIPLES GESTORES'` y detección de excepciones (`SIN CUENTA EN CRM`, `REVISAR CUENTAS`, `REVISAR OPERACIONES`, `REVISAR ASIGNACION`, `EXCLUIR`, `REINCORPORAR`, `ACTUALIZAR EXCLUSION`, `ACTUALIZAR GESTOR`).
    - Protección estricta: nunca modifica `GESTOR_ASIGNADO`, `ACUM_PAGO`, `DEUDA_CAPITAL`, `FLG_CUENTAS` ni periodos distintos al autorizado.

### 3.2 Cola, Bloqueo Compartido, Recuperación e Idempotencia

- **Cola y recuperación (`src/reports/queue.rs`)**:
  - `recover_stale_in_progress` recupera ejecuciones atascadas en estado intermedio ante caídas antes de procesar nuevos lotes.
  - `fetch_pending_incremental` recupera lotes pendientes filtrando por periodo/estado y `mark_batch_status` registra la transición final de cada lote de forma idempotente.
- **Ejecutor (`src/reports/executor.rs`)**:
  - `refresh_nuevo_gestor_incremental`, `refresh_incremental_for_run_ids` y `process_pending_reports_incremental` coordinan la resolución de grupos, invocan `sp_refresh_nuevo_gestor_incremental_202612`, verifican auditoría en `asignaciones_log_gestores` y cierran el lote.
- **Integración con Motor y CLI (`src/config.rs`, `src/sync/engine.rs`, `src/database/pool.rs`, `src/cli.rs`, `src/main.rs`)**:
  - `AppConfig::report_mode()` soporta `ReportMode::Full` y `ReportMode::Incremental`.
  - Cuando `KP_SYNC_EXECUTE_REPORTS=true` y el modo es `Incremental`, `sync::engine` despacha la actualización incremental tras el ciclo CDC respetando el bloqueo distribuido compartido (`DistributedSyncLock`).
  - `Commands::Reports` permite ejecutar manualmente el reproceso/recuperación de reportes pendientes usando `DbPools::init_target_only` y `DistributedSyncLock`.

---

## 4. Pruebas y Verificación en Laboratorio

- **Prueba unitaria** (`tests/unit_tests.rs`):
  - `rust16_report_resolver_extracts_insert_update_delete_before_after_images`: valida la extracción exacta de imágenes `alcance_anterior` y `alcance_nuevo` ante `INSERT`, `UPDATE` y `DELETE` en `users`, `clientes_cuentas` y `asignar_clientes`.
- **Pruebas de integración y equivalencia** (`tests/reports_incremental_tests.rs`):
  - `report_01_equivalence_full_vs_incremental_crud_and_rules`: verifica equivalencia celda a celda entre `sp_refresh_nuevo_gestor_202612` y `sp_refresh_nuevo_gestor_incremental_202612` frente a CRUD, `MULTIPLES GESTORES`, preservación de `GESTOR_ASIGNADO`, pagos, capital y periodos históricos.
  - `report_02_exclusions_and_exceptions_equivalence`: verifica equivalencia exacta en gestores excluidos, tabla de excluidas y clasificación de excepciones.
  - `report_03_shared_lock_recovery_idempotency_and_no_full_cartera_scan`: valida contención con `DistributedSyncLock` y `GET_LOCK('kp_reportes_asignaciones_carga', 0)`, recuperación `recover_stale_in_progress`, idempotencia de re-ejecución y ausencia de escaneo completo de cartera mediante `Handler_read_rnd_next`.

---

## 5. Rollback Seguro de Laboratorio

Para revertir únicamente los artefactos de laboratorio en MySQL sin afectar `kp_control`, `kp_crm_replica` ni Python V2.1:

```sql
DROP DATABASE IF EXISTS kp_reportes_v16_test;
DROP USER IF EXISTS 'kp_sync_reports_v16'@'%';
```

Y para desactivar el disparo automático de reportes en cualquier entorno, mantener `KP_SYNC_EXECUTE_REPORTS=false`.
