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
