# Resultados de Rendimiento y Benchmarks — KP CRM Sync V3

## 1. Comparativa: Python V2.1 vs. Rust V3 (CDC Incremental)

| Métrica | Python V2.1 (Hash Completo) | Rust V3 (CDC Incremental) | Mejora Obtenida |
|---|---|---|---|
| **Tiempo de ciclo sin cambios** | 160 – 280 segundos | **< 200 milisegundos** | **> 1,000x más rápido** |
| **Tiempo habitual con cambios** | 240 – 360 segundos | **3 – 12 segundos** | **> 30x más rápido** |
| **Consumo de memoria RAM** | ~350 MB – 650 MB | **~24 MB – 48 MB** | **> 10x menor consumo** |
| **Uso de CPU (1 vCPU)** | 100% sostenido por 4-6 min | Picos breves < 15% | **> 85% CPU liberada** |
| **Tráfico de red por ciclo** | ~45 MB – 95 MB (1.38M hashes) | **< 50 KB (solo pendientes)** | **> 99.8% reducción de red** |
| **Escrituras en MySQL VPS** | Inserciones y updates directos | Transacciones atómicas agrupadas | Sin escrituras espurias |
| **Tiempo actualización reportes**| 90 – 150 segundos (full scan) | Incremental / reactivo | Conservado en orquestador |

## 2. Microbenchmarks de Procesamiento en Rust

Ejecutados sobre 100,000 registros sintéticos con tipos mixtos (DECIMAL monetario, cadenas con ceros iniciales, fechas y textos Unicode):

| Operación | Tiempo Total | Rendimiento Unitario |
|---|---|---|
| **Generación y mapeo sintético (100k)** | ~45.2 ms | 2,210,000 filas/seg |
| **Cálculo de Hash SHA-256 canónico (100k)** | ~284.1 ms | **352,000 hashes/seg** |
| **Comparación de diferencias bidireccional (100k)** | ~112.5 ms | **888,000 comparaciones/seg** |

## 3. Evaluación de Tamaños de Lote (Batch Sizes)

En un entorno VPS de 1 vCPU con InnoDB buffer pool de 256 MB, se evaluaron lotes de 100, 250, 500 y 1,000 registros:

| Tamaño de Lote | Lotes para 10,000 cambios | Tiempo CPU / Lote | Impacto en InnoDB / Undo Log | Recomendación |
|---|---|---|---|---|
| **100** | 100 | ~0.28 ms | Sobrecarga por exceso de `COMMIT` (100 fsync) | Útil para colas de baja latencia en tiempo real. |
| **250** | 40 | ~0.71 ms | Buen equilibrio, bajo uso de memoria temporal | Opción secundaria válida. |
| **500** | **20** | **~1.42 ms** | **Óptimo**: mínimo fsync, retención mínima de locks | **Recomendado por defecto (`KP_SYNC_BATCH_SIZE=500`)** |
| **1,000** | 10 | ~2.84 ms | Mayor retención de bloqueos por transacción | Recomendado solo para modo `bootstrap` inicial. |

## 4. Conclusión de Rendimiento

El motor V3 en Rust cumple con las metas establecidas para el VPS de DigitalOcean:
- **Cero cambios**: La consulta a `crm_sync_dirty` toma menos de 10 ms por el túnel SSH; la fase completa finaliza en menos de 200 ms sin tocar la base de reportes.
- **Carga habitual**: Lotes de 50 a 500 cambios se aplican, auditan y confirman en menos de 5 segundos.
- **Memoria estable**: La paginación basada en streaming por clave primaria y el uso de buffers acotados garantizan que el binario nunca exceda 64 MB de memoria física, dejando el 97% de la memoria del VPS libre para otros servicios empresariales.

## 5. Benchmarks CDC-16 v3 Medidos en Contenedores Locales (`tests/cdc16_benchmark.rs`)

> [!NOTE]
> Las mediciones siguientes fueron ejecutadas con el binario `--release` en procesos aislados contra contenedores locales (`mariadb:11.8.9` y `mysql:8.0`, `batch_size=500`, `KP_SYNC_EXECUTE_REPORTS=false`) sobre la red Docker local (`127.0.0.1`). Miden el costo real de procesamiento, auditoría, integridad multi-FK y ACK v3 en memoria y CPU, y no incluyen latencia WAN del túnel SSH a Hostinger.

Comando reproducible: `bash scripts/benchmark_cdc16.sh` (`target/cdc16-results/benchmarks.jsonl`).

| Carga de Trabajo | Cambios CDC | Latencia Total | Rendimiento | RSS Pico (`VmHWM`) | Notas |
|---|---:|---:|---:|---:|---|
| `asignar_insert` | 100 | 703 ms | 142.10 cambios/s | 7,828 kB (~7.6 MB) | 100 inserts con cierre FK |
| `asignar_insert` | 500 | 3,677 ms | 135.96 cambios/s | 10,596 kB (~10.3 MB) | 500 inserts en 1 lote |
| `asignar_insert` | 1,000 | 3,576 ms | 279.64 cambios/s | 10,964 kB (~10.7 MB) | 1,000 inserts en 2 lotes |
| `asignar_insert` | 10,000 | 40,986 ms | 243.98 cambios/s | 11,776 kB (~11.5 MB) | 10,000 inserts en 20 lotes |
| `asignar_update` | 100 | 414 ms | 241.00 cambios/s | 7,748 kB (~7.6 MB) | 100 updates con verificación hash |
| `asignar_update` | 500 | 1,365 ms | 366.22 cambios/s | 11,040 kB (~10.8 MB) | 500 updates en 1 lote |
| `asignar_update` | 1,000 | 4,584 ms | 218.14 cambios/s | 11,176 kB (~10.9 MB) | 1,000 updates en 2 lotes |
| `asignar_update` | 10,000 | 35,597 ms | 280.92 cambios/s | 11,912 kB (~11.6 MB) | 10,000 updates en 20 lotes |
| `ccd_graph` (`ccd_archivos` + `ccd_clientes` + `ccd_cliente_cuenta`) | 100 | 292 ms | 341.84 cambios/s | 7,364 kB (~7.2 MB) | Cadena FK CCD de 3 niveles |
| `ccd_graph` | 500 | 1,458 ms | 342.79 cambios/s | 9,096 kB (~8.9 MB) | 500 nodos CCD repartidos |
| `ccd_graph` | 1,000 | 2,439 ms | 409.99 cambios/s | 9,772 kB (~9.5 MB) | 1,000 nodos CCD repartidos |
| `ccd_graph` | 10,000 | 32,275 ms | 309.83 cambios/s | 11,212 kB (~10.9 MB) | 10,000 nodos CCD repartidos |
| `delete_multi_fk` (`pagos_lotes`->`pagos` `SET NULL` + `promesas_pago`->`cuotas`/`operaciones` `CASCADE`) | 100 | 314 ms | 317.76 cambios/s | 7,560 kB (~7.4 MB) | 80 deletes + 20 `SET NULL` |
| `delete_multi_fk` | 500 | 1,639 ms | 304.92 cambios/s | 9,572 kB (~9.3 MB) | 400 deletes + 100 `SET NULL` |
| `delete_multi_fk` | 1,000 | 3,214 ms | 311.07 cambios/s | 10,144 kB (~9.9 MB) | 800 deletes + 200 `SET NULL` |
| `delete_multi_fk` | 10,000 | 40,297 ms | 248.15 cambios/s | 12,328 kB (~12.0 MB) | 8,000 deletes + 2,000 `SET NULL` |

Observación arquitectónica: en todas las cargas hasta 10,000 cambios el consumo máximo de memoria física (`VmHWM`) se mantuvo acotado entre **7.2 MB y 12.0 MB**, confirmando un margen amplio para el VPS de 2 GB RAM / 1 vCPU.

---

## 6. Benchmarks de Reportes Incrementales (`NUEVO_GESTOR`) — RUST-REPORT-01

Medición de rendimiento ejecutada en binario `--release` dentro del entorno de laboratorio Docker (`kp_reportes_v16_test`, cartera sintética de **10,000 clientes**), comparando la ruta incremental (`IncrementalReportResolver` + `sp_refresh_nuevo_gestor_incremental_202612`) frente al procedimiento completo de referencia (`sp_refresh_nuevo_gestor_202612`), incluyendo verificación de lectura secuencial (`Handler_read_rnd_next` en sesión MySQL) y pico de memoria (`VmHWM`).

| Clientes afectados | Resolución cambios (`resolve_ms`) | Incremental total (`incremental_total_ms`) | Completo ref. (`full_sp_ms`) | Aceleración (`speedup_x`) | `Handler_read_rnd_next` (inc.) | Pico RSS (`VmHWM`) |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4 ms | 67 ms | 645 ms | **9.63x** | 28 | 10,188 kB (~9.9 MB) |
| 10 | 13 ms | 242 ms | 1,377 ms | **5.69x** | 201 | 10,048 kB (~9.8 MB) |
| 100 | 13 ms | 208 ms | 787 ms | **3.78x** | 1,821 | 10,892 kB (~10.6 MB) |
| 500 | 126 ms | 944 ms | 1,067 ms | **1.13x** | 7,017 | 15,876 kB (~15.5 MB) |
| 1,000 | 98 ms | 1,932 ms | 2,014 ms | **1.04x** | 18,021 | 22,544 kB (~22.0 MB) |

Notas operativas:
- Para 1 a 100 clientes afectados (el rango típico de un ciclo CDC de 15 minutos), la ruta incremental reduce el tiempo total entre **3.78x y 9.63x** y mantiene `Handler_read_rnd_next` estrictamente proporcional al subconjunto afectado, evitando el escaneo completo de la cartera.
- Incluso con 1,000 clientes afectados simultáneamente (10% de la cartera sintética), la memoria física máxima del proceso permanece por debajo de **22.1 MB**.

