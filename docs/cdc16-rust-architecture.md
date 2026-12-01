# Arquitectura CDC-16 v3 (`RUST-16`) — KP CRM Sync V3

## 1. Contrato y Alcance Autorizado

El motor soporta dos protocolos estrictamente aislados mediante `KP_SYNC_PROTOCOL` (`v3` por defecto para CDC-16; `legacy_v2` únicamente para el piloto histórico de 3 tablas):

- **Manifiesto canónico embebido**: [`sql/contracts/manifest-v3.json`](../sql/contracts/manifest-v3.json) (`SHA-256 = 148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f`), validado contra los dumps estructurales de origen y réplica.
- **Cobertura exacta**: **16 tablas** y **194 columnas** en orden topológico (`migrations`, `users`, `notifications`, `pagos_lotes`, `ccd_archivos`, `ccd_association_runs`, `clientes_cuentas`, `asignar_clientes`, `cliente_bloqueos`, `cna_solicitudes`, `ccd_clientes`, `pagos`, `promesas_pago`, `ccd_cliente_cuenta`, `promesa_cuotas`, `promesa_operaciones`).
- **Exclusiones estrictas de seguridad**: Nunca se leen, comparan, registran en auditoría ni replican `users.email`, `users.email_verified_at`, `users.password`, `users.remember_token` ni `notifications.data`.

## 2. Identidades CDC (`uint` y `text`) y Colaciones UCA

Implementado en [`src/domain/key.rs`](../src/domain/key.rs) y [`src/database/connection.rs`](../src/database/connection.rs):

- **Claves numéricas (`uint`)**: `migrations.id` se valida estrictamente como `u32` (`0..=4294967295`) y las 14 tablas numéricas restantes como `u64` sin pérdida de precisión (`cast/regex` estricto sin redondeo flotante).
- **Claves de texto (`text`)**: `notifications.id` (`CHAR(36) utf8mb4_unicode_ci`) se representa por sus bytes UTF-8 exactos (`varbinary`/`char` ≤ 36 caracteres).
- **Resolución de alias `utf8mb4_unicode_ci`**: `fetch_rows_by_cdc_keys_conn` utiliza `JSON_TABLE` unido por `id = jt.__req_id` para asociar alias lógicos (p. ej. `'Avisó-😀'` vs `'AVISO-😀'`) y propagar movimientos exactos de PK (`ON DUPLICATE KEY UPDATE id = VALUES(id)` y `DELETE ... WHERE BINARY id = BINARY ?`).

## 3. Tipos Exactos y Hash Determinista (`ManifestV3`)

Implementado en [`src/domain/manifest.rs`](../src/domain/manifest.rs):

- Todas las conexiones de origen y destino ejecutan `SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci` y `SET SESSION time_zone = '+00:00'` en `after_connect`.
- **Formato binario canónico por celda (`compute_spec_row_digest`)**: `0x00` para `NULL`; `0x01 || u64_be(len) || raw_bytes` para valores no nulos.
  - `DECIMAL(M,D)`: escala fija validada contra el manifiesto sin conversión a punto flotante (`rust_decimal`).
  - `LONGTEXT` JSON (`ccd_association_runs.filters`): preservación literal byte a byte (espacios/formato intactos).
  - `DATE` / `DATETIME` / `TIMESTAMP`: normalización `YYYY-MM-DD` / `YYYY-MM-DD HH:MM:SS` en UTC.
  - `numdoc`, `operacion`: tratados como texto preservando ceros iniciales.

## 4. Integridad Referencial de las 16 FKs y Protocolo `crm_sync_ack_batch_v3`

Implementado en [`src/cdc/consumer.rs`](../src/cdc/consumer.rs), [`src/cdc/ack_batch_v3.rs`](../src/cdc/ack_batch_v3.rs) y [`src/sync/batch.rs`](../src/sync/batch.rs):

- **Snapshot consistente y cierre DAG**: `MariaDbCdcV3Reader::fetch_snapshot_batch_v3` abre una transacción `REPEATABLE READ` con `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ` + `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`, expande padres faltantes e incorpora paginadamente todos los hijos en destino (`RESTRICT`, `SET NULL` y `CASCADE`, mediante keyset `id > ?`) cuyo padre está ausente en origen antes de liberar la vista de origen.
- **Orden de escritura en destino y verificación por fila**: `UPSERT` en orden topológico (padres antes que hijos) y `DELETE` en orden topológico inverso (hijos antes que padres), verificando individualmente cada hijo en `source_rows` antes de propagar las 16 relaciones reales del manifiesto: **10 `SET NULL`** (`asignar_clientes` -> `users`/`clientes_cuentas`, `ccd_cliente_cuenta` -> `users`, `pagos` -> `pagos_lotes`, `promesas_pago` -> `users`), **3 `CASCADE`** (`cliente_bloqueos.user_id -> users.id`, `promesa_cuotas.promesa_id -> promesas_pago.id`, `promesa_operaciones.promesa_id -> promesas_pago.id`) y **3 `RESTRICT`** (`ccd_clientes.ccd_archivo_id -> ccd_archivos.id`, `ccd_cliente_cuenta.ccd_cliente_id -> ccd_clientes.id`, `ccd_cliente_cuenta.cliente_cuenta_id -> clientes_cuentas.id`). Toda auditoría en `crm_sync_cambios` preserva el 100% de las columnas autorizadas, la primera imagen anterior y la última imagen posterior.
- **ACK Batch v3 y Recuperación COMMIT–ACK**: Todo `COMMIT` en destino persiste recibos durables en `crm_sync_cdc_revisions` (incluyendo `NO_OP`s) antes de invocar `CALL crm_sync_ack_batch_v3(p_epoch, p_items)` (dos parámetros; `manifest_sha256` se verifica desde `crm_sync_state_v3` durante la lectura de snapshot y antes del lote). Ante caídas entre `COMMIT` y `ACK` (o entre `ACK` y la resolución local), la siguiente ejecución recupera los recibos no confirmados mediante `resolve_ack_v3_batches` validando eco byte a byte y estados `confirmed | superseded | already_absent | pending_epoch_check`.

## 5. Bootstrap, Reconciliación y Entorno Piloto Candidato Aislado (`v16`)

- **Bootstrap v3 (`src/sync/bootstrap.rs`)**: `--dry-run` realiza lectura de snapshot consistente de las 16 tablas validando tipos, FKs y hashes sin mutar destino; `--apply` carga staging temporal aislado `_stage_v16_*` por paginación PK (cero `OFFSET`), valida conteos/integridad y publica baseline + `epoch` + `manifest_sha256` atómicamente en `crm_sync_state_local`.
- **Reconciliación v3 (`src/reconciliation/engine.rs`)**: compara streaming paginado por PK y hashes por tabla entre origen y destino con soporte de reparación (`--repair`) e igualdad de bytes en `notifications`.
- **Aislamiento piloto candidato**:
  - Esquema destino candidato: `kp_crm_replica_v16_test` (`sql/pilot_v16/01_pilot_v16_target_schema.sql`), conservando todos los índices de consulta/reporte y omitiendo FKs físicas y `UNIQUE` secundarios bloqueantes según el patrón de `replica.sql`.
  - Base de control candidata: `kp_control_v16_test` (`sql/pilot_v16/02_pilot_v16_control_schema.sql`).
  - Usuario dedicado: `kp_sync_pilot_v16` (`sql/pilot_v16/03_pilot_v16_grants.sql`) y plantilla `.env.pilot16.example` (`KP_SYNC_EXECUTE_REPORTS=false`).
  - Scripts de rollback completos: [`sql/pilot_v16/04_pilot_v16_rollback.sql`](../sql/pilot_v16/04_pilot_v16_rollback.sql) y [`sql/contracts/cdc16_source_v3_rollback.sql`](../sql/contracts/cdc16_source_v3_rollback.sql).
