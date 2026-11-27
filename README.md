# KP CRM Sync V3

> **Motor de Sincronización Incremental y Reconciliación de Alto Rendimiento desarrollado en Rust para KP INVEST**

KP CRM Sync V3 es un motor de sincronización de datos de misión crítica diseñado para replicar de forma continua, incremental y transaccional la base de datos MariaDB del CRM en Hostinger hacia una réplica MySQL 8.0 en un VPS DigitalOcean.

El sistema reemplaza la versión Python V2.1, reduciendo el tiempo de sincronización de más de 4 minutos a menos de 200 milisegundos en ciclos sin cambios y menos de 10 segundos en ciclos habituales, con un uso mínimo de CPU y memoria (< 48 MB RAM) adecuado para un VPS de 1 vCPU y 2 GB de RAM.

---

## 1. Características Principales

- **CDC Incremental Reactivo**: Extrae exclusivamente los cambios registrados en la cola de modificaciones `crm_sync_dirty` en MariaDB Hostinger a través del túnel SSH (puerto 13306).
- **Transaccionalidad e Idempotencia Persistente**: Cada lote se aplica en MySQL bajo una transacción atómica que incluye la fila de negocio, la auditoría en `kp_control.crm_sync_cambios`, la revisión en `kp_control.crm_sync_cdc_revisions` y las tareas en `kp_control.crm_sync_reportes_pendientes`. Un fallo de red antes del ACK a Hostinger nunca genera duplicados.
- **Protección de Datos Sensibles**: Exclusión estricta de contraseñas (`password`), tokens (`remember_token`) y secretos de autenticación de la réplica.
- **Preservación Estricta de Tipos**: Preservación de ceros iniciales en identificadores (`numdoc`, `operacion`, `dni`) y cálculo monetario exacto mediante `rust_decimal::Decimal`.
- **Reconciliación por Streaming**: Modo de recuperación y auditoría masiva mediante paginación secuencial por clave primaria (`WHERE id > ? ORDER BY id ASC LIMIT ?`), evitando totalmente `OFFSET` y con protección anti-borrado masivo.
- **Bloqueo Distribuido Exclusivo**: Implementación de `GET_LOCK` con heartbeat para evitar ejecuciones simultáneas sobre la misma réplica.
- **Actualización de Reportes (`NUEVO_GESTOR`)**: Integración con el procedimiento `sp_refresh_nuevo_gestor` para el periodo activo `202611`, protegiendo el campo histórico `GESTOR_ASIGNADO` y aplicando reglas de exclusión operativa.
- **Cola Persistente de Reportes**: Permite recuperar reportes pendientes o desfasados tras una falla, incluso si no existen nuevos cambios CDC en origen.
- **Diagnóstico Integral (`doctor`)**: Verificación de conectividad, versiones, esquemas, permisos y cola de pendientes en modo solo lectura.

---

## 2. Arquitectura del Repositorio

```text
KP-CRM-Sync/
├── Cargo.toml                  # Definición de paquete, dependencias y perfiles optimizados
├── rust-toolchain.toml         # Versión estable de Rust
├── .env.example                # Plantilla documentada de variables de configuración
├── docker/
│   ├── docker-compose.yml      # Entorno aislado local (MariaDB 11.4 + MySQL 8.0)
│   ├── source-init/            # Esquema y semillas sintéticas de origen (Hostinger)
│   └── target-init/            # Esquemas de réplica, control y reportes (VPS)
├── src/
│   ├── main.rs                 # Punto de entrada CLI y despachador de subcomandos
│   ├── lib.rs                  # Exportación modular de la biblioteca
│   ├── cli.rs                  # Definición de argumentos y subcomandos Clap
│   ├── config.rs               # Carga de entorno y soporte systemd LoadCredential
│   ├── error.rs                # Jerarquía tipada de errores (thiserror)
│   ├── domain/                 # Catálogo de tablas, filas canónicas y hashing SHA-256
│   ├── database/               # Pools SQLx asíncronos y servicios de consulta
│   ├── cdc/                    # Contrato desacoplado e implementación MariaDB
│   ├── sync/                   # Motor incremental, procesamiento por lotes y bloqueos
│   ├── reconciliation/         # Comparación masiva por streaming de cursores
│   ├── reports/                # Ejecutor de stored procedures y cola persistente
│   ├── audit/                  # Registro de auditoría crm_sync_cambios y runs
│   └── metrics/                # Métricas de latencia y rendimiento por fase
├── sql/
│   ├── replica/                # Esquema de réplica transaccional (16 tablas)
│   ├── control/                # Esquema de control, auditoría e idempotencia
│   ├── source_cdc/             # Esquema provisional CDC (crm_sync_dirty)
│   ├── reports/                # Esquema de reportes y sp_refresh_nuevo_gestor
│   └── diagnostics/            # Consultas de verificación del modo doctor
├── deploy/
│   ├── systemd/                # Unidades systemd (servicio oneshot y timer 15 min)
│   └── scripts/                # Scripts de orquestación y rollback a Python
├── docs/                       # Documentación técnica exhaustiva
└── tests/
    ├── unit_tests.rs           # Pruebas unitarias de hashing, seguridad y tipos
    └── integration_tests.rs    # Pruebas de integración contra MariaDB y MySQL reales
```

---

## 3. Guía de Inicio Rápido (Entorno Local)

### 3.1. Levantar Bases de Datos de Prueba con Docker

```bash
cd docker
docker compose up -d
cd ..
```

Esto iniciará:
- **MariaDB 11.4 (Origen)** en el puerto local `13306` (simulando el túnel SSH de Hostinger).
- **MySQL 8.0.46 (Destino)** en el puerto local `23306` con las bases `kp_crm_replica`, `kp_control` y `kp_reportes`.

### 3.2. Configuración Local

Copiar la plantilla de configuración:

```bash
cp .env.example .env
```

### 3.3. Comandos de la Interfaz CLI

```bash
# 1. Diagnóstico de conectividad, permisos y tablas (Solo lectura)
cargo run -- doctor

# 2. Consultar estado del CDC, réplica y reportes pendientes
cargo run -- status

# 3. Sincronización incremental en modo simulación (Dry-Run)
cargo run -- sync --dry-run

# 4. Sincronización incremental real (Apply)
cargo run -- sync --apply

# 5. Reconciliación masiva en modo simulación
cargo run -- reconcile --dry-run --tables asignar_clientes,clientes_cuentas

# 6. Reconciliación aplicando discrepancias detectadas
cargo run -- reconcile --apply --tables asignar_clientes

# 7. Ejecutar suite de pruebas unitarias
cargo test --test unit_tests

# 8. Ejecutar benchmarks de rendimiento
cargo bench
```

---

## 4. Despliegue en el VPS de DigitalOcean

Consultar la guía paso a paso en [docs/deployment.md](docs/deployment.md) y el procedimiento de recuperación en [docs/recovery.md](docs/recovery.md).

Archivos systemd preparados:
- `deploy/systemd/kp-crm-sync-v3.service`
- `deploy/systemd/kp-crm-sync-v3.timer` (ejecución cada 15 minutos)
- Script de reversión inmediata: `deploy/scripts/rollback-to-python.sh`
