# KP INVEST — RUST-PROD-05 | ARQUITECTURA DE CONSUMO POWER QUERY

## 1. Arquitectura Definitiva

```text
Hostinger CRM (MariaDB)
   └─► Rust CDC-16 (kp-crm-sync cada 5 min)
          └─► VPS MySQL 8.0 (kp_crm_replica)
                 └─► Generador Mensual + Refresco Incremental (kp_reportes)
                        └─► vw_asignaciones_powerquery (Solo Lectura, SQL SECURITY INVOKER)
                               └─► Excel Power Query (vía túnel SSH / VPN)
```

Rust **no genera archivos `.xlsx` ni `.csv`**. Se retiraron `src/reports/excel_exporter.rs`, el subcomando `export-asignacion`, `ExportAsignacionArgs`, `excel_filename_for_period` y la dependencia `rust_xlsxwriter` (junto con sus transitivas `zip`, `zopfli`, `tempfile`, etc.).

---

## 2. Estructura Definitiva de Tablas y Vistas (`kp_reportes`)

| Objeto | Tipo | Propósito |
|---|---|---|
| `asignaciones` | Tabla principal (multiperiodo) | Fotografía de apertura y estado vigente por `(PERIODO, ID)` con índice `idx_asig_periodo_id (PERIODO, ID)` y `idx_asig_periodo_doc_ent_cos` |
| `asignaciones_cuentas_apertura` | Tabla relación | Mapa de cuentas por `(periodo, cuenta_id)` y `(periodo, reporte_id)` |
| `asignaciones_pagos_vinculados` | Tabla auditoría | Trazabilidad 1:1 por `(PERIODO, PAGO_ID)` hacia `REPORTE_ID` (`VINCULADO`, `AMBIGUO`, `SIN_CORRESPONDENCIA`, `CARTERA_EXCLUIDA`) |
| `asignaciones_pagos_historicos` | Tabla normalizada | Pagos consolidados por `(PERIODO, REPORTE_ID, PERIODO_PAGO)` |
| `asignaciones_cosechas_fechas` | Tabla auxiliar ligera (~29 filas) | `FECHA_COMPRA` por `(ENTIDAD, COSECHA)` sincronizada dinámicamente desde `kp_crm_replica.clientes_cuentas.fecha_compra` |
| `asignaciones_pagos_resumen_pq` | Tabla pre-consolidada PQ | Acumulados `ACUM_2019..2025`, `ACUM_PARCIAL_VENTANA`, `PAG_M6..PAG_M1` y `ACUM_PAGO` por PK `(PERIODO, REPORTE_ID)` para `eq_ref` O(1) |
| `asignaciones_periodo_metadata` | Tabla metadatos (1 fila/mes) | Encabezados comerciales dinámicos (`MEJOR GESTION <MES>`, `ACUM_ENE_MAY26`, `PAG_JUN26..PAG_NOV26`, etc.) |
| `vw_asignaciones_powerquery` | Vista (`SQL SECURITY INVOKER`) | Todos los canales (`KP INVEST`, `OUT`, `JUDICIAL`) y todos los periodos: `PERIODO`, `ID` + **51 columnas comerciales exactas** |
| `vw_asignaciones_powerquery_vigente` | Vista (`SQL SECURITY INVOKER`) | Subconjunto del periodo activo vigente según `America/Lima` |
| `vw_asignaciones_powerquery_metadata` | Vista (`SQL SECURITY INVOKER`) | Metadatos para renombrado automático de columnas en Power Query |
| `vw_asignaciones_control_actualizacion`, `vw_asignaciones_actualizadas`, `vw_data_operativa_kp` | Vistas preservadas | Mantenidas para consumidores existentes; corregidas para usar `PAG_M1` dinámico y excluir pagos tardíos ya vinculados en `asignaciones_pagos_vinculados` |

---

## 3. Consultas SQL Oficiales

### Asignación vigente (periodo activo `America/Lima`)
```sql
SELECT *
FROM kp_reportes.vw_asignaciones_powerquery_vigente
ORDER BY ID ASC;
```

### Selección de un periodo histórico o específico (p. ej. diciembre 2026 o enero 2027)
```sql
SELECT *
FROM kp_reportes.vw_asignaciones_powerquery
WHERE PERIODO = 202612
ORDER BY ID ASC;
```

### Encabezados dinámicos del periodo seleccionado
```sql
SELECT *
FROM kp_reportes.vw_asignaciones_powerquery_metadata
WHERE PERIODO = 202612;
```

---

## 4. Conexión Segura y Script M de Power Query (Encabezados Dinámicos)

### Requisito de conexión remota
- **NO** exponer el puerto `3306` de MySQL a Internet.
- Abrir un túnel SSH local desde la estación del analista (o usar VPN privada):
```bash
ssh -N -L 13307:127.0.0.1:3306 <usuario_ssh>@<IP_VPS>
```
- Conectar Power Query a `127.0.0.1:13307`, base de datos `kp_reportes`, usuario `kp_powerquery_ro`.

### Script Power Query (Lenguaje M) con renombrado automático y sin roturas mensuales
```powerquery
let
    PeriodoObjetivo = 202612, // Cambiar a 202701 o usar parámetro de Excel

    // 1. Leer datos consolidados (nombres técnicos estables: PAG_M6..PAG_M1, ACUM_PARCIAL_VENTANA)
    DatosRaw = MySQL.Database(
        "127.0.0.1:13307",
        "kp_reportes",
        [Query = "SELECT * FROM kp_reportes.vw_asignaciones_powerquery WHERE PERIODO = " & Number.ToText(PeriodoObjetivo)]
    ),

    // 2. Leer encabezados comerciales dinámicos del periodo
    MetaRaw = MySQL.Database(
        "127.0.0.1:13307",
        "kp_reportes",
        [Query = "SELECT * FROM kp_reportes.vw_asignaciones_powerquery_metadata WHERE PERIODO = " & Number.ToText(PeriodoObjetivo)]
    ),
    Meta = MetaRaw{0},

    // 3. Retirar identificadores técnicos (PERIODO, ID) para dejar exactamente las 51 columnas comerciales
    SoloComerciales = Table.RemoveColumns(DatosRaw, {"PERIODO", "ID"}),

    // 4. Renombrar dinámicamente las columnas dependientes del mes/año sin romper la consulta al cambiar de periodo
    Renombrado = Table.RenameColumns(
        SoloComerciales,
        {
            {"MEJOR_GESTION_MES_ANT", Meta[ETIQUETA_MEJOR_GESTION_MES_ANT]},
            {"ACUM_PARCIAL_VENTANA", Meta[ETIQUETA_ACUM_PARCIAL]},
            {"PAG_M6", Meta[ETIQUETA_PAG_M6]},
            {"PAG_M5", Meta[ETIQUETA_PAG_M5]},
            {"PAG_M4", Meta[ETIQUETA_PAG_M4]},
            {"PAG_M3", Meta[ETIQUETA_PAG_M3]},
            {"PAG_M2", Meta[ETIQUETA_PAG_M2]},
            {"PAG_M1", Meta[ETIQUETA_PAG_M1]}
        }
    )
in
    Renombrado
```

---

## 5. Permisos Mínimos (Solo Lectura)

Definidos en `sql/migrations/04_powerquery_views_and_readonly_user.sql`. Debido a que las vistas utilizan `SQL SECURITY INVOKER`, la cuenta `kp_powerquery_ro@127.0.0.1` recibe exclusivamente `SELECT` sobre:
- `kp_reportes.vw_asignaciones_powerquery`
- `kp_reportes.vw_asignaciones_powerquery_vigente`
- `kp_reportes.vw_asignaciones_powerquery_metadata`
- `kp_reportes.asignaciones`
- `kp_reportes.asignaciones_cosechas_fechas`
- `kp_reportes.asignaciones_pagos_resumen_pq`
- `kp_reportes.asignaciones_periodo_metadata`

Sin `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `ALTER`, `DROP`, sin acceso a `kp_crm_replica.users` (`email`) ni `kp_control`, y sin usar `root`.

---

## 6. Resultados Reales de Rendimiento SQL (238,712 filas × 51 columnas + 250,813 cuentas)

Medidos sobre MySQL `8.0.46` con `238,712` registros en `202612` (+ `10,000` históricos en `202611`), `250,813` filas en `asignaciones_cuentas_apertura`, `238,712` filas en `asignaciones_pagos_resumen_pq` y `29` cosechas en `asignaciones_cosechas_fechas`:

| Métrica | Resultado medido |
|---|---|
| Plan `EXPLAIN` tabla `a` (`asignaciones`) | `type = ref`, índice `idx_asig_periodo_doc_ent_cos` (`PERIODO = 202612`), `Extra = NULL` |
| Plan `EXPLAIN` tabla `cf` (`asignaciones_cosechas_fechas`) | `type = eq_ref`, `PRIMARY` (`ENTIDAD, COSECHA`), `1 row/lookup` |
| Plan `EXPLAIN` tabla `pq` (`asignaciones_pagos_resumen_pq`) | `type = eq_ref`, `PRIMARY` (`PERIODO, REPORTE_ID`), `1 row/lookup` |
| `Using temporary` / `Using filesort` | **0 (Ninguno)** |
| `EXPLAIN ANALYZE` (servidor SQL, 238,712 filas) | **1,161 ms** (primera fila en **0.087 ms**) |
| Lectura completa de cliente (238,712 × 53 cols) | **5,625 ms** (5.63 s) |
| 2 consultas simultáneas concurrentes (477,424 filas) | **8,610 ms** (8.61 s) |
| Impacto sobre CDC cada 5 minutos | Nulo: lecturas MVCC de solo lectura sin bloqueos de tabla ni `LOCK IN SHARE MODE` |

---

## 7. Conciliación de Diciembre 2026

Último corte productivo confirmado: `238,712` registros, `234,274` documentos únicos, `250,813` cuentas, capital `897,383,791.41`, acumulado físico anterior `2,446,170.90`.
- Cada pago en `asignaciones_pagos_vinculados` se identifica exclusivamente por `pagos.id` (sin deduplicar por monto/fecha/operación/lote).
- Cualquier diferencia respecto al acumulado físico anterior (`2,446,170.90`) queda auditada explícitamente por `ESTADO_VINCULO` (`VINCULADO`, `AMBIGUO`, `SIN_CORRESPONDENCIA`, `CARTERA_EXCLUIDA`) y por la exclusión estricta de pagos del mes vigente (`>= 2026-12-01`) de la fotografía de apertura.
- La distribución de metas (`asignaciones_metas_distribucion`) nunca altera `DEUDA_CAPITAL`, `INTERES`, `DEUDA_TOTAL` ni `ACUM_PAGO`.

---

## 8. Procedimiento de Despliegue y Reversión (solo previa autorización operativa)

### Despliegue
```bash
sudo systemctl stop kp-crm-sync-rust.timer
sudo cp /opt/kp-crm-sync-rust/kp-crm-sync /opt/kp-crm-sync-rust/kp-crm-sync.bak.prev
sudo install -m 0755 kp-crm-sync /opt/kp-crm-sync-rust/kp-crm-sync

# 1. Migraciones aditivas de Asignaciones V2 y Power Query
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/02_asignaciones_v2_schema_and_views.sql
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/04_powerquery_views_and_readonly_user.sql
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/03_rust_prod_03_views_prod.sql

# 2. Simulación y validación antes de aplicar
/opt/kp-crm-sync-rust/kp-crm-sync asignaciones-v2 --dry-run --periodo 202612
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes -e "EXPLAIN SELECT * FROM vw_asignaciones_powerquery WHERE PERIODO = 202612;"

sudo systemctl start kp-crm-sync-rust.timer
```

### Reversión
```bash
sudo systemctl stop kp-crm-sync-rust.timer
sudo cp /opt/kp-crm-sync-rust/kp-crm-sync.bak.prev /opt/kp-crm-sync-rust/kp-crm-sync
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes -e "
DROP VIEW IF EXISTS vw_asignaciones_powerquery_vigente;
DROP VIEW IF EXISTS vw_asignaciones_powerquery_metadata;
DROP VIEW IF EXISTS vw_asignaciones_powerquery;
"
sudo systemctl start kp-crm-sync-rust.timer
```
