# Arquitectura del Sistema — KP CRM Sync V3

## 1. Visión General

KP CRM Sync V3 es un motor de sincronización incremental y reconciliación de datos de alto rendimiento desarrollado en **Rust**, diseñado para replicar de forma continua los datos operativos desde la base de datos MariaDB del CRM en Hostinger hacia una réplica transaccional MySQL 8.0 en un VPS DigitalOcean.

El sistema reemplaza la arquitectura V2.1 basada en Python, eliminando la necesidad de comparar millones de registros en cada ciclo de 15 minutos y reduciendo la latencia de replicación de minutos a segundos.

```mermaid
flowchart LR
    subgraph Hostinger Shared Hosting
        MariaDB[(MariaDB CRM)]
        CDC[crm_sync_dirty]
        Trg[Triggers / Events]
        MariaDB -->|Cambios| Trg --> CDC
    end

    subgraph Red y Túnel
        Tunnel[Túnel SSH 13306]
    end

    CDC -->|Lectura por lotes| Tunnel

    subgraph DigitalOcean VPS 1 vCPU 2GB RAM
        Tunnel --> Engine[Motor Rust V3]
        Lock[Advisory Lock MySQL]
        Audit[kp_control.crm_sync_cambios]
        Idemp[kp_control.crm_sync_cdc_revisions]
        Queue[kp_control.crm_sync_reportes_pendientes]
        Replica[(kp_crm_replica)]
        Reports[(kp_reportes.asignaciones)]
        SP[sp_refresh_nuevo_gestor]

        Engine <--> Lock
        Engine -->|Tx Atómica| Replica
        Engine -->|Tx Atómica| Audit
        Engine -->|Tx Atómica| Idemp
        Engine -->|Tx Atómica| Queue
        Engine -.->|ACK Reversado| CDC
        Queue --> SP --> Reports
    end
```

## 2. Principios de Diseño

1. **Eficiencia en recursos restringidos**: El VPS destino cuenta únicamente con 1 vCPU, 2 GB de RAM y 256 MB de InnoDB Buffer Pool. El motor mantiene un pool de conexiones reducido (5 en origen, 8 en destino) y ejecuta streaming acotado por clave primaria con paginación sin `OFFSET`.
2. **Atomicidad estricta**: Cada lote de cambios se aplica en una sola transacción en MySQL que incluye:
   - Los datos de negocio en `kp_crm_replica`.
   - El registro de auditoría en `kp_control.crm_sync_cambios`.
   - La revisión CDC en `kp_control.crm_sync_cdc_revisions`.
   - El encolado de reportes afectados en `kp_control.crm_sync_reportes_pendientes`.
3. **Idempotencia y recuperación ante fallos**: Un fallo entre el `COMMIT` en destino y la confirmación en origen nunca duplica registros ni altera auditorías. Las revisiones consolidadas se recuerdan persistentemente y se re-confirman de manera idempotente.
4. **Protección de datos sensibles**: Columnas como `password`, `remember_token`, tokens de acceso y secretos de autenticación están excluidas permanentemente de la lista de replicación.
5. **Preservación estricta de tipos de datos**:
   - `numdoc`, `operacion` y `dni` se gestionan como texto conservando ceros iniciales (e.g., `00123456`).
   - Los montos monetarios se manipulan con precisión decimal exacta (`rust_decimal::Decimal`), evitando errores de punto flotante binario.

## 3. Componentes Modulares

| Módulo | Responsabilidad |
|---|---|
| `cli` | Interfaz de comandos con subcomandos `doctor`, `status`, `sync`, `reconcile`, `bootstrap`. |
| `config` | Carga de variables de entorno y soporte nativo para `systemd LoadCredential`. |
| `domain::table` | Catálogo centralizado de las 16 tablas del CRM, columnas autorizadas, claves primarias y orden de dependencias. |
| `domain::row` | Abstracción canónica de filas de base de datos con tipado seguro y extracción de alcance. |
| `domain::hash` | Algoritmo SHA-256 canónico para comparación determinista de registros entre motores heterogéneos. |
| `database::pool` | Gestión de pools asíncronos SQLx para MariaDB y MySQL con timeouts configurables. |
| `database::connection` | Servicios de bajo nivel para consultas parametrizadas, verificación de tablas y columnas. |
| `cdc::contract` | Interfaz desacoplada `CdcSourceReader` para el consumo y confirmación de eventos pendientes. |
| `cdc::consumer` | Implementación concreta de lectura sobre `crm_sync_dirty` en MariaDB. |
| `sync::lock` | Bloqueo distribuido exclusivo (`GET_LOCK`) con heartbeat y registro en base de datos. |
| `sync::batch` | Procesamiento atómico, deduplicación intra-lote y aplicación en MySQL. |
| `sync::engine` | Orquestador de sincronización incremental con control de presupuesto de tiempo. |
| `reconciliation::streaming` | Paginación secuencial por cursor `WHERE id > ? ORDER BY id ASC LIMIT ?`. |
| `reconciliation::comparator` | Fusión y detección de inserciones, modificaciones y eliminaciones mediante hashes. |
| `reconciliation::engine` | Motor de reconciliación masiva con protección anti-borrado masivo accidental. |
| `reports::queue` | Cola persistente de tareas de actualización de reportes. |
| `reports::executor` | Integración protegida con Stored Procedures (`sp_refresh_nuevo_gestor`) y validación del periodo `202611`. |
| `audit::logger` | Trazabilidad histórica en `crm_sync_cambios` y control de ejecuciones en `crm_sync_runs`. |

## 4. Flujo de Ejecución Incremental (Ciclo de 15 Minutos)

```mermaid
sequenceDiagram
    autonumber
    participant Engine as KP CRM Sync V3
    participant Lock as MySQL Lock
    participant Source as MariaDB Hostinger
    participant Target as MySQL Replica
    participant Control as kp_control
    participant SP as Stored Procedures

    Engine->>Lock: Adquirir GET_LOCK('kp_crm_sync_lock', 10)
    Engine->>Control: Verificar revisiones no confirmadas (Recuperación)
    alt Existen revisiones pendientes de ACK
        Engine->>Source: ACK DELETE FROM crm_sync_dirty WHERE revision_id IN (...)
        Engine->>Control: UPDATE crm_sync_cdc_revisions confirmed_to_source = 1
    end
    Engine->>Control: INSERT INTO crm_sync_runs (estado = 'running')
    loop Lotes acotados (500 reg)
        Engine->>Source: SELECT FROM crm_sync_dirty LIMIT 500
        Engine->>Source: SELECT fila de negocio fresca
        Engine->>Target: SELECT fila actual en réplica
        Engine->>Target: BEGIN TRANSACTION
        Engine->>Target: INSERT / UPDATE / DELETE en tabla de negocio
        Engine->>Control: INSERT en crm_sync_cambios
        Engine->>Control: INSERT en crm_sync_cdc_revisions
        Engine->>Control: INSERT en crm_sync_reportes_pendientes
        Engine->>Target: COMMIT
        Engine->>Source: DELETE FROM crm_sync_dirty WHERE id = ? AND revision_id = ?
        Engine->>Control: UPDATE crm_sync_cdc_revisions confirmed_to_source = 1
    end
    Engine->>SP: CALL kp_reportes.sp_refresh_nuevo_gestor(202611, 1)
    Engine->>Control: UPDATE crm_sync_runs (estado = 'success')
    Engine->>Lock: RELEASE_LOCK('kp_crm_sync_lock')
```
