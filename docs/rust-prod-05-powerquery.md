# KP INVEST — RUST-PROD-05 | VALIDACIÓN FINAL POWER QUERY Y RUNBOOK DE DESPLIEGUE

## 1. Arquitectura Definitiva

```text
Hostinger CRM (MariaDB)
   └─► Rust CDC-16 (kp-crm-sync cada 5 min)
          └─► VPS MySQL 8.0 (kp_crm_replica)
                 └─► Generador Mensual + Refresco Incremental (kp_reportes)
                        ├─► vw_asignaciones_powerquery (todos los canales y periodos)
                        ├─► vw_asignaciones_pagos_anuales_pq (acumulados anuales dinámicos)
                        └─► vw_asignaciones_powerquery_metadata (encabezados dinámicos)
                               └─► Excel Power Query (solo lectura vía túnel SSH / VPN)
```

Rust **no genera archivos `.xlsx` ni `.csv`**. Se mantienen todas las correcciones comerciales, de concurrencia, integridad referencial y recuperación.

---

## 2. Estructura Definitiva de Tablas y Vistas (`kp_reportes`)

| Objeto | Tipo | Propósito |
|---|---|---|
| `asignaciones` | Tabla principal multiperiodo | Fotografía de apertura y estado vigente por `(PERIODO, ID)` con índice `idx_asig_periodo_id` |
| `asignaciones_cuentas_apertura` | Tabla relación | Mapa de cuentas por `(periodo, cuenta_id)` y `(periodo, reporte_id)` |
| `asignaciones_pagos_vinculados` | Tabla auditoría | Trazabilidad 1:1 por `(PERIODO, PAGO_ID)` (`VINCULADO`, `AMBIGUO`, `SIN_CORRESPONDENCIA`, `CARTERA_EXCLUIDA`) |
| `asignaciones_pagos_historicos` | Tabla normalizada | Pagos consolidados por `(PERIODO, REPORTE_ID, PERIODO_PAGO)` |
| `asignaciones_pagos_anuales_pq` | Tabla normalizada anual | Acumulados anuales completos (`ACUM_2019..ACUM_2026..`) + parcial opcional (`ACUM_ENE_MAY26`, `ACUM_ENE27`, etc.) por PK `(PERIODO, REPORTE_ID, ANIO)` — sin columnas físicas fijas ni mezcla de años |
| `asignaciones_pagos_resumen_pq` | Tabla resumen PQ | PK `(PERIODO, REPORTE_ID)`: `ACUM_ANIOS_COMPLETOS`, `ACUM_PARCIAL_VENTANA`, `PAG_M6..PAG_M1`, `ACUM_PAGO` |
| `asignaciones_gestiones_mensuales` | Tabla gestiones | PK `(PERIODO, REPORTE_ID)`: `PERIODO_GESTION`, `MEJOR_REACCION`, `ULTIMA_GESTION`, `MEJOR_GESTION_MES_ANT` (nunca reutiliza noviembre en enero) |
| `asignaciones_cosechas_fechas` | Tabla fechas (~29 filas) | PK `(ENTIDAD, COSECHA)`: `FECHA_COMPRA` sincronizada dinámicamente desde `kp_crm_replica.clientes_cuentas.fecha_compra` |
| `asignaciones_periodo_metadata` | Tabla metadatos | PK `(PERIODO)`: `ANIOS_COMPLETOS_HASTA`, `TIENE_PARCIAL`, `ETIQUETA_MEJOR_GESTION_MES_ANT`, `ETIQUETA_ACUM_PARCIAL`, `ETIQUETA_PAG_M6..M1` |
| `asignaciones_metas_recalc_pendientes` | Cola duradera | Recuperación determinista de recálculo de metas tras reasignaciones entre canales (`OUT ↔ KP INVEST ↔ JUDICIAL`) |
| `vw_asignaciones_powerquery` | Vista (`SQL SECURITY INVOKER`) | Todos los canales y periodos, `eq_ref` por PK, sin fallback a meses fijos ni exposición de PII/correos |
| `vw_asignaciones_powerquery_vigente` | Vista (`SQL SECURITY INVOKER`) | Periodo activo vigente en `America/Lima` |
| `vw_asignaciones_pagos_anuales_pq` | Vista (`SQL SECURITY INVOKER`) | Fuente normalizada para pivot anual dinámico en Power Query |
| `vw_asignaciones_powerquery_metadata` | Vista (`SQL SECURITY INVOKER`) | Metadatos de encabezados dinámicos por periodo |

---

## 3. Script M Definitivo de Power Query (Encabezados y Años 100% Dinámicos)

Funciona sin modificaciones en diciembre 2026 (51 cols), enero 2027 (51 cols), julio 2027 (51 cols, sin parcial), agosto 2027 (52 cols), enero 2028 (52 cols), agosto 2028 (53 cols) y periodos históricos como noviembre 2026:

```powerquery
let
    // Parámetro configurable: cambiar al YYYYMM deseado (vigente o histórico, ej. 202611, 202612, 202701, 202707, 202808)
    PeriodoObjetivo = 202612,
    Servidor = "127.0.0.1:13307",
    BaseDatos = "kp_reportes",
    PeriodoTxt = Number.ToText(PeriodoObjetivo),

    // 1. Datos base consolidados (nombres técnicos estables + todos los canales)
    BaseRaw = MySQL.Database(
        Servidor,
        BaseDatos,
        [Query = "SELECT * FROM kp_reportes.vw_asignaciones_powerquery WHERE PERIODO = " & PeriodoTxt & " ORDER BY ID ASC"]
    ),

    // 2. Metadatos dinámicos del periodo seleccionado
    MetaRaw = MySQL.Database(
        Servidor,
        BaseDatos,
        [Query = "SELECT * FROM kp_reportes.vw_asignaciones_powerquery_metadata WHERE PERIODO = " & PeriodoTxt]
    ),
    Meta = MetaRaw{0},

    // 3. Acumulados anuales completos + parcial normalizados -> Pivot dinámico sin columnas fijas 2019..2025
    AnualesRaw = MySQL.Database(
        Servidor,
        BaseDatos,
        [Query = "SELECT REPORTE_ID, ANIO, ETIQUETA, MONTO FROM kp_reportes.vw_asignaciones_pagos_anuales_pq WHERE PERIODO = " & PeriodoTxt & " ORDER BY ANIO ASC"]
    ),
    ListaAnios = List.Numbers(2019, Meta[ANIOS_COMPLETOS_HASTA] - 2019 + 1),
    EtiquetasAniosCompletos = List.Transform(ListaAnios, each "ACUM_" & Number.ToText(_)),
    EtiquetasAnuales =
        if Meta[TIENE_PARCIAL] = 1 and Meta[ETIQUETA_ACUM_PARCIAL] <> null
        then List.Combine({EtiquetasAniosCompletos, {Meta[ETIQUETA_ACUM_PARCIAL]}})
        else EtiquetasAniosCompletos,

    AnualesSinAnio = Table.RemoveColumns(AnualesRaw, {"ANIO"}),
    AnualesPivot =
        if Table.IsEmpty(AnualesSinAnio)
        then #table(List.Combine({{"REPORTE_ID"}, EtiquetasAnuales}), {})
        else Table.Pivot(AnualesSinAnio, EtiquetasAnuales, "ETIQUETA", "MONTO", List.Sum),

    // Asegurar que existan todas las columnas anuales esperadas incluso si algún año tiene 0.00 en todo el periodo
    AnualesCompletas = List.Accumulate(
        EtiquetasAnuales,
        AnualesPivot,
        (tbl, colName) =>
            if Table.HasColumns(tbl, colName)
            then Table.ReplaceValue(tbl, null, 0, Replacer.ReplaceValue, {colName})
            else Table.AddColumn(tbl, colName, each 0, type number)
    ),

    // 4. Unir base + acumulados anuales pivotados por ID = REPORTE_ID
    Unido = Table.NestedJoin(BaseRaw, {"ID"}, AnualesCompletas, {"REPORTE_ID"}, "Anuales", JoinKind.LeftOuter),
    Expandido = Table.ExpandTableColumn(Unido, "Anuales", EtiquetasAnuales, EtiquetasAnuales),
    SinNulosAnuales = Table.ReplaceValue(Expandido, null, 0, Replacer.ReplaceValue, EtiquetasAnuales),

    // 5. Retirar columnas técnicas de enlace y renombrar dinámicamente mes anterior + 6 meses móviles
    SinTecnicas = Table.RemoveColumns(SinNulosAnuales, {"PERIODO", "ID", "ACUM_ANIOS_COMPLETOS", "ACUM_PARCIAL_VENTANA"}),
    Renombrado = Table.RenameColumns(
        SinTecnicas,
        {
            {"MEJOR_GESTION_MES_ANT", Meta[ETIQUETA_MEJOR_GESTION_MES_ANT]},
            {"PAG_M6", Meta[ETIQUETA_PAG_M6]},
            {"PAG_M5", Meta[ETIQUETA_PAG_M5]},
            {"PAG_M4", Meta[ETIQUETA_PAG_M4]},
            {"PAG_M3", Meta[ETIQUETA_PAG_M3]},
            {"PAG_M2", Meta[ETIQUETA_PAG_M2]},
            {"PAG_M1", Meta[ETIQUETA_PAG_M1]}
        }
    ),

    // 6. Orden comercial definitivo: 35 base + anuales dinámicos + 6 meses móviles + ACUM_PAGO + ESTADO_PAGO
    ColsBase = {
        "CADENA", "FECHA_COMPRA", "NRO_DOC_TIT", "TITULAR", "SIG_CLIT.", "CANT._CTAS.",
        "TIPO_MONTO", "AÑO_CAST.", "DPTO.", "ZONA", "R_KAPITAL", "EDAD", "SEXO",
        "ESTADO CIVIL", "SEGMENTO", "SUBSEGMENTO", "MC", "SITUACION", "MEJOR REACCION",
        "ULTIMA GESTION", Meta[ETIQUETA_MEJOR_GESTION_MES_ANT], "CEL1", "CEL2", "CEL3",
        "ORIGEN", "ENTIDAD", "COSECHA", "CANAL", "T_CANAL", "GESTOR_ASIGNADO", "NUEVO_GESTOR",
        "META", "CAPITAL", "INTERES", "DEUDA_TOTAL"
    },
    ColsMoviles = {
        Meta[ETIQUETA_PAG_M6], Meta[ETIQUETA_PAG_M5], Meta[ETIQUETA_PAG_M4],
        Meta[ETIQUETA_PAG_M3], Meta[ETIQUETA_PAG_M2], Meta[ETIQUETA_PAG_M1],
        "ACUM_PAGO", "ESTADO_PAGO"
    },
    Final = Table.ReorderColumns(Renombrado, List.Combine({ColsBase, EtiquetasAnuales, ColsMoviles}))
in
    Final
```

---

## 4. Procedimiento Consolidado de Despliegue y Reversión (NO ejecutar sin autorización)

### Fase A — Preflight y Validación de Binario (solo lectura)
```bash
# 1. Validar binario y SHA-256 oficial del artefacto CI
sha256sum -c kp-crm-sync.sha256

# 2. Verificar compatibilidad de SO y GLIBC del VPS (requiere Ubuntu 24.04 / GLIBC >= 2.39)
lsb_release -a
ldd --version | head -n 1
ldd ./kp-crm-sync

# 3. Validar estructuras productivas actuales (solo lectura)
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf -e "
SHOW TABLES IN kp_reportes LIKE 'asignaciones%';
SHOW COLUMNS FROM kp_crm_replica.users LIKE 'email';
SELECT manifest_sha256, epoch FROM kp_control_crm_sync.crm_sync_state_local WHERE id = 1;
"
```

### Fase B — Detención Controlada y Verificación de Inactividad
```bash
# 4. Detener timer de 5 minutos
sudo systemctl stop kp-crm-sync-rust.timer

# 5. Verificar que NO exista ninguna ejecución activa de kp-crm-sync
while systemctl is-active --quiet kp-crm-sync-rust.service; do
  echo "Esperando finalización de kp-crm-sync-rust.service..."
  sleep 2
done
pgrep -af kp-crm-sync || echo "OK: sin procesos activos"
```

### Fase C — Coordinación Laravel/Hostinger (`users.email`) y Actualización de Contrato CDC
1. Aplicar en Hostinger (por el equipo/agente de `kpinvest-crm-app`, siguiendo `docs/laravel-cdc-v3-users-email-request.md`) la actualización del contrato CDC v3 que habilita `users.email` (manifest SHA-256: `65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c`).
2. Instalar el nuevo binario en el VPS preservando respaldo del anterior:
```bash
sudo cp /opt/kp-crm-sync-rust/kp-crm-sync /opt/kp-crm-sync-rust/kp-crm-sync.bak.prev
sudo install -m 0755 ./kp-crm-sync /opt/kp-crm-sync-rust/kp-crm-sync
```
3. Migrar `kp_crm_replica.users.email` y actualizar el `manifest_sha256` local:
```bash
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_crm_replica < sql/migrations/01_rust_prod_02_users_email.sql
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_control_crm_sync -e "
UPDATE crm_sync_state_local
SET manifest_sha256 = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c'
WHERE id = 1;
"
```
4. Verificar `doctor`, ejecutar backfill idempotente de correos y reconciliar `users`:
```bash
/opt/kp-crm-sync-rust/kp-crm-sync doctor
/opt/kp-crm-sync-rust/kp-crm-sync backfill-users-email --dry-run --batch-size 500
/opt/kp-crm-sync-rust/kp-crm-sync backfill-users-email --apply --batch-size 500
/opt/kp-crm-sync-rust/kp-crm-sync reconcile --tables users --dry-run
```

### Fase D — Migraciones de Asignaciones V2, Power Query y Vistas
```bash
# 0. Respaldar las 3 vistas productivas originales ANTES de aplicar cambios (requisito de reversión)
sudo mkdir -p /etc/kp-crm-sync/backups
mysqldump --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf --no-data --skip-triggers --skip-routines \
  kp_reportes vw_asignaciones_control_actualizacion vw_asignaciones_actualizadas vw_data_operativa_kp \
  > /etc/kp-crm-sync/backups/views_pre_prod05.sql

# 1. Tablas aditivas y semillas INSERT IGNORE (no sobrescribe metas modificadas)
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/02_asignaciones_v2_schema_and_views.sql

# 2. Tablas normalizadas anuales, gestiones mensuales, cola de metas y vistas Power Query
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/04_powerquery_views_and_readonly_user.sql

# 3. Actualización de las 3 vistas productivas existentes (PAG_M1 dinámico, SITUACION real)
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/03_rust_prod_03_views_prod.sql

# 4. Backfill histórico de noviembre 2026 (solo lectura sobre `asignaciones`; recupera fotografía física si no hay pagos_historicos)
/opt/kp-crm-sync-rust/kp-crm-sync backfill-historical-pq --periodo 202611 --dry-run
/opt/kp-crm-sync-rust/kp-crm-sync backfill-historical-pq --periodo 202611 --apply

# 5. Crear cuenta de solo lectura `kp_powerquery_ro@127.0.0.1` siguiendo la plantilla de 04_powerquery_views_and_readonly_user.sql
```

### Fase E — Dry-Run, Validación, Apply Autorizado y Reactivación del Timer
```bash
# 1. Dry-run obligatorio (rollback transaccional)
/opt/kp-crm-sync-rust/kp-crm-sync asignaciones-v2 --dry-run --periodo 202612

# 2. Apply autorizado (solo tras validar totales del dry-run contra el corte de diciembre)
/opt/kp-crm-sync-rust/kp-crm-sync asignaciones-v2 --apply --periodo 202612

# 3. Validar plan EXPLAIN (cero Using temporary / Using filesort) y conteos en Power Query
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes -e "
EXPLAIN SELECT * FROM vw_asignaciones_powerquery WHERE PERIODO = 202612;
SELECT COUNT(*) AS filas, COUNT(DISTINCT NRO_DOC_TIT) AS docs, SUM(CAPITAL) AS capital, SUM(META) AS meta
FROM vw_asignaciones_powerquery WHERE PERIODO = 202612;
"

# 4. Reactivar timer y verificar primera ejecución real de sincronización CDC
sudo systemctl start kp-crm-sync-rust.timer
sudo systemctl start kp-crm-sync-rust.service
sudo journalctl -u kp-crm-sync-rust.service -n 40 --no-pager
/opt/kp-crm-sync-rust/kp-crm-sync status
```

### Fase F — Reversión Completa y Consistente (Ambos Servidores)
**IMPORTANTE**: Nunca restaurar únicamente el binario sin revertir también el contrato CDC en ambos servidores:
```bash
# 1. Detener timer y esperar fin de servicio
sudo systemctl stop kp-crm-sync-rust.timer
while systemctl is-active --quiet kp-crm-sync-rust.service; do sleep 2; done

# 2. Restaurar binario anterior en VPS
sudo cp /opt/kp-crm-sync-rust/kp-crm-sync.bak.prev /opt/kp-crm-sync-rust/kp-crm-sync

# 3. Revertir contrato CDC en Hostinger (equipo Laravel) al manifest previo (148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f)
#    y restaurar el hash en kp_control_crm_sync del VPS:
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_control_crm_sync -e "
UPDATE crm_sync_state_local
SET manifest_sha256 = '148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f'
WHERE id = 1;
"

# 4. Retirar vistas nuevas de Power Query y RESTAURAR las 3 vistas productivas originales respaldadas en Fase D
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes -e "
DROP VIEW IF EXISTS vw_asignaciones_powerquery_vigente;
DROP VIEW IF EXISTS vw_asignaciones_pagos_anuales_pq;
DROP VIEW IF EXISTS vw_asignaciones_powerquery_metadata;
DROP VIEW IF EXISTS vw_asignaciones_powerquery;
"
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < /etc/kp-crm-sync/backups/views_pre_prod05.sql

# 5. Validar doctor y reactivar timer
/opt/kp-crm-sync-rust/kp-crm-sync doctor
sudo systemctl start kp-crm-sync-rust.timer
```
