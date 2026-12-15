# KP-CRM-Sync — RUST-PROD-06: Prevención de Bloqueo (Starvation) en la Cola Incremental de Reportes

## 1. Problema Productivo

Durante el primer lote real de reportes incrementales (5,000 tareas, 42,615 grupos evaluados), 12 excepciones comerciales provocaron que las 5,000 tareas del lote quedaran en estado `deferred`, mientras existían 42,926 tareas adicionales en estado `pending`.

En `src/reports/queue.rs`, `ReportQueue::fetch_pending_incremental` consultaba:

```sql
WHERE (estado IN ('pending', 'failed') AND intentos < 5) OR estado = 'deferred'
ORDER BY id ASC
LIMIT 5000
```

Esto causaba tres efectos combinados:
1. **Inanición (starvation)**: las 5,000 tareas `deferred` con `id` más antiguo ocupaban el 100% del `LIMIT 5000` en cada ciclo, impidiendo el avance de las 42,926 tareas `pending`.
2. **Ciclos de reintento inmediato**: las excepciones persistentes se reprocesaban en cada ejecución del timer sin enfriamiento (backoff).
3. **Contaminación de lotes mixtos**: si `pending` y `deferred` se agrupaban en un mismo lote por `periodo`, las excepciones persistentes de las tareas `deferred` podían arrastrar tareas `pending` sanas a `deferred`.

---

## 2. Solución Implementada

### 2.1 Priorización estricta + backoff controlado y equitativo (`src/reports/queue.rs`)

- **Fase 1 (Prioridad absoluta)**: `fetch_pending_incremental` selecciona primero hasta `limit` tareas con `estado IN ('pending', 'failed') AND intentos < 5 ORDER BY id ASC LIMIT ?`. Mientras existan 5,000 o más tareas `pending`/`failed`, las tareas `deferred` no bloquean el drenaje.
- **Fase 2 (Reintento controlado y equitativo de `deferred`)**: únicamente cuando queda capacidad (`primary.len() < limit`), selecciona hasta `deferred_retry_budget(limit, primary.len()) = min(limit - primary.len(), 500)` tareas `deferred` cuya ventana de backoff haya vencido, ordenadas por `updated_at_utc ASC, id ASC` (rotación round-robin sin `OFFSET`):
  - `intentos = 1`: 15 min (`900 s`)
  - `intentos = 2`: 30 min (`1800 s`)
  - `intentos = 3`: 60 min (`3600 s`)
  - `intentos = 4`: 120 min (`7200 s`)
  - `intentos >= 5`: 240 min (`14400 s`, tope constante; nunca se descartan ni se completan artificialmente)
- **Recuperación tras caída (`recover_stale_in_progress`)**: las tareas huérfanas en `in_progress` (> 15 min) con `intentos >= 5` vuelven a `deferred` (en lugar de `failed`), evitando pérdida silenciosa de tareas diferidas tras interrupciones.

### 2.2 Aislamiento de carriles (`src/reports/executor.rs`)

- En `process_pending_reports_incremental_with_active_period`, las tareas se agrupan por `(periodo, is_deferred)`:
  - Primero se ejecuta el carril `(periodo, false)` (`pending`/`failed`), completamente aislado de `(periodo, true)` (`deferred`).
  - Así, los nuevos cambios CDC sanos completan (`completed`) sin contaminarse con excepciones persistentes de lotes `deferred` que coincidan en el mismo ciclo.
  - En caso de error transitorio de BD en el carril `deferred`, las tareas retornan a `deferred` preservando `metadatos_alcance`.
  - No se modifican reglas comerciales, metas, exclusiones ni protección de periodos históricos.

---

## 3. Compatibilidad de Esquema y Despliegue / Reversión

- **Migraciones SQL**: **ninguna**. Utiliza exclusivamente las columnas existentes en `kp_control_crm_sync.crm_sync_reportes_pendientes` (`id`, `estado`, `intentos`, `updated_at_utc`, `metadatos_alcance`).
- **Despliegue en VPS (solo con autorización explícita)**:
  1. Detener `kp-crm-sync-rust.timer` y confirmar que `kp-crm-sync-rust.service` no está activo.
  2. Reemplazar el binario Linux release verificando el checksum `SHA-256` del artefacto de CI.
  3. Reactivar `kp-crm-sync-rust.timer`.
- **Reversión**:
  1. Detener `kp-crm-sync-rust.timer`.
  2. Restaurar el binario anterior verificado.
  3. Reactivar `kp-crm-sync-rust.timer`. No requiere rollback de BD.

---

## 4. Cobertura de Pruebas

- `tests/unit_tests.rs`: `test_rust_prod_06_deferred_backoff_and_fair_retry_budget`.
- `tests/reports_incremental_tests.rs`:
  - `test_rust_prod_06_5000_deferred_and_42926_pending_no_starvation` (5,000 `deferred` antiguas + 42,926 `pending` + rotación equitativa round-robin).
  - `test_rust_prod_06_persistent_exceptions_cdc_progress_and_resolution` (excepciones persistentes sin reintentos inmediatos, backoff exponencial, avance de nuevos cambios CDC aislados, y reintento/resolución conservando `metadatos_alcance`).
  - `test_period_rollover_dec_to_jan_blocks_historical_and_retries_deferred_exceptions` (protección histórica + backoff controlado + resolución).
  - Suite completa existente de pagos, metas, gestores y protección histórica (`asignaciones_v2_prod_tests`, `cdc16_integration_tests`, `integration_tests`).
