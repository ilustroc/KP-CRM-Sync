# Contrato CDC y Adaptador Desacoplado

## 1. Contexto

El CRM Laravel de KP INVEST se encuentra en un entorno de hosting compartido en Hostinger. Por restricciones de infraestructura, no es posible instalar servicios daemon, Kafka, Redis, RabbitMQ ni agentes de captura basados en binarios externos en dicho servidor.

La captura de modificaciones debe realizarse dentro del motor MariaDB o a través del ciclo de vida del modelo Eloquent en Laravel, persistiendo eventos en una cola transaccional denominada provisionalmente `crm_sync_dirty`.

## 2. Contrato Provisional de `crm_sync_dirty`

La estructura acordada provisionalmente para la cola de modificaciones en Hostinger es:

```sql
CREATE TABLE `crm_sync_dirty` (
  `id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  `tabla` VARCHAR(64) NOT NULL,
  `fila_id` VARCHAR(64) NOT NULL,
  `accion` ENUM('INSERT', 'UPDATE', 'DELETE') NOT NULL,
  `revision_id` VARCHAR(64) NOT NULL,
  `created_at_utc` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  KEY `idx_tabla_id` (`tabla`, `id`),
  KEY `idx_created` (`created_at_utc`),
  UNIQUE KEY `unique_revision` (`tabla`, `revision_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

### Significado de los Campos:
- `id`: Identificador autoincremental que define el orden secuencial de captura.
- `tabla`: Nombre físico de la tabla afectada (ej. `asignar_clientes`, `clientes_cuentas`, `users`).
- `fila_id`: Clave primaria de la fila modificada convertida a texto.
- `accion`: Tipo de operación ocurrida (`INSERT`, `UPDATE`, `DELETE`).
- `revision_id`: UUID único que identifica esta modificación específica. Impide colisiones de confirmación si una fila cambia nuevamente antes de que el motor confirme la anterior.
- `created_at_utc`: Marca de tiempo en UTC con microsegundos.

## 3. Desacoplamiento en Rust (`CdcSourceReader`)

Para no depender rígidamente del esquema exacto mientras el equipo de Laravel finaliza el desarrollo, el motor Rust interactúa exclusivamente a través del trait `CdcSourceReader`:

```rust
#[async_trait::async_trait]
pub trait CdcSourceReader: Send + Sync {
    async fn fetch_pending_batch(
        &self,
        tables: &[CrmTable],
        limit: usize,
    ) -> Result<Vec<CdcRecord>>;

    async fn acknowledge_revisions(
        &self,
        records: &[CdcRecord],
    ) -> Result<usize>;
}
```

Cualquier cambio futuro en la tabla de Hostinger (por ejemplo, renombrar columnas o cambiar a un procedimiento almacenado) requerirá únicamente ajustar la implementación `MariaDbDirtyTableReader` sin modificar la lógica del motor de replicación ni la reconciliación.

## 4. Reglas Críticas del Protocolo de Confirmación (ACK)

1. **Nunca confirmar antes del COMMIT**: Un registro de `crm_sync_dirty` solo se confirma si la transacción correspondiente en la réplica MySQL se cerró exitosamente con `COMMIT`.
2. **Confirmación atómica por revisión**: La eliminación en origen se ejecuta filtrando tanto por `id` como por `revision_id`:
   ```sql
   DELETE FROM crm_sync_dirty WHERE id = ? AND revision_id = ?
   ```
   Si la fila de negocio fue modificada nuevamente en el CRM mientras el lote se procesaba en el VPS, `revision_id` habrá cambiado, por lo que el `DELETE` afectará 0 filas y el nuevo cambio permanecerá en cola para el siguiente ciclo.
3. **Idempotencia persistente**: El VPS almacena las revisiones procesadas en `kp_control.crm_sync_cdc_revisions`. Si la conexión de red falla después del `COMMIT` en destino pero antes de enviar el `DELETE` a Hostinger, el proceso siguiente detectará la revisión como ya aplicada, enviará el ACK y evitará duplicar auditorías o reescribir datos en la réplica.
