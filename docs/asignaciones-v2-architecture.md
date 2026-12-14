# ASIGNACIONES V2 — Generador Mensual Independiente

## 1. Arquitectura y desacoplamiento

El generador **Asignaciones V2** (`kp-crm-sync asignaciones-v2 [--dry-run | --apply] [--periodo YYYYMM]`) opera de forma completamente independiente del ciclo CDC cada 5 minutos (`kp-crm-sync-rust.timer`), coordinándose con el refresco incremental de gestores mediante el bloqueo cooperativo `GET_LOCK('kp_reportes_asignaciones_carga', 0)` en conexión dedicada.

### Tablas mantenidas en `kp_reportes`

1. `asignaciones`: tabla multi-periodo principal; conserva `GESTOR_ASIGNADO` (histórico de apertura), mantiene `NUEVO_GESTOR`, y conserva intactas las columnas históricas mensuales previas hasta completar la migración de consumidores.
2. `asignaciones_cuentas_apertura`: desglose idempotente por periodo de cuentas de apertura (`cliente_cuenta_id`, `documento`, `operacion`, `entidad`, `cosecha`, `deuda_capital`, `deuda_total`).
3. `asignaciones_pagos_historicos`: historial normalizado desde 2019 por `(periodo_asignacion, reporte_id, periodo_pago)` con deduplicación estricta por `pagos.id` para evitar duplicaciones cuando existen múltiples operaciones, entidades o cosechas.
4. `asignaciones_metas_objetivos`: configuración mensual de metas por `(periodo, canal, gestor, cosecha)` con prevención estricta de objetivos duplicados (general + cosecha) y bandera `confirmado`.
5. `asignaciones_metas`: auditoría de distribución proporcional exacta a céntimos (`SUM(meta_asignada) == meta_grupo`).
6. `asignaciones_catalogo_mc`: catálogo de mapeo `SITUACION -> MC` (`CD+`, `CD-`, `CI`, `NC`, `SG`).
7. `asignaciones_excluidas_<YYYYMM>`: tablas de exclusiones dinámicas por periodo.

---

## 2. Reglas de negocio implementadas

- **Protección de periodos históricos**: Rechaza estrictamente cualquier `periodo < periodo_activo_lima` (calculado dinámicamente en `America/Lima` UTC-5). Nunca modifica noviembre ni periodos anteriores.
- **Historial de pagos dinámico**:
  - Ventana móvil de los 6 meses anteriores al periodo (`previous_n_periods(periodo, 6)`, soportando el cambio diciembre 2026 -> enero 2027).
  - Acumulados anuales dinámicos desde 2019 (`dynamic_payment_years`).
  - Acumulado parcial del periodo (`ACUM_PAGO_PARCIAL`), fecha del último pago (`FECHA_ULTIMO_PAGO`), estado (`CON PAGO EN PERIODO` / `CON PAGO HISTORICO` / `SIN PAGOS`) y conciliación estricta `SUM(asignaciones_pagos_historicos.monto_pagado) == SUM(asignaciones.ACUM_PAGO)`.
- **Metas comerciales y distribución proporcional**:
  - Fórmula exacta en `Decimal`: `META_CLIENTE = META_GRUPO * CAPITAL_CLIENTE / CAPITAL_TOTAL_GRUPO` con ajuste determinista de redondeo a céntimos (`0.00` diferencia).
  - Asesores internos elegibles: **S/ 38,000.00** por defecto salvo objetivo específico por cosecha.
  - Empresas: por `(periodo, canal, gestor, cosecha)`.
  - Gestores con **meta cero obligatoria (`0.00`, nunca `NULL`)**: `BOLSA` y variantes, `MONTOS=<250`, `MONTOS MENORES`, `MONTOS PEQUEÑOS`, `FALLECIDO`, `FALLECIDOS`, `ARMANDO CAMONES`, `GISELLA GAONA`.
  - Gestores excluidos de asignación operativa activa: `Cancelados`, `Consorcio De Abogados Del Perú`, `Recupera Asociados`, `FinanCobro` y carteras `Sembrando`.
- **Clasificaciones**:
  - `SEGMENTO = NULL`, `SUBSEGMENTO = NULL`.
  - `SITUACION`: conserva la clasificación existente en `asignaciones` sin inventar reglas comerciales faltantes; reporta los registros pendientes en `registros_situacion_pendiente`.
  - `MC`: determinado vía `asignaciones_catalogo_mc` (`CD+`, `CD-`, `CI`, `NC`, `SG`).
- **Vistas productivas (`sql/migrations/02_asignaciones_v2_schema_and_views.sql`)**:
  - `vw_asignaciones_actualizadas`: multi-periodo, sin filtros hardcodeados.
  - `vw_asignaciones_control_actualizacion`: métricas de control dinámicas por periodo.
  - `vw_data_operativa_kp`: corregida para exponer `a.SITUACION` real (en lugar de `NULL` constante) junto con `MC`, `META` y resumen de pagos históricos.

---

## 3. Pendientes comerciales que requieren confirmación (no alterados automáticamente)

1. **ESCALL**: Se preservan las 29 cosechas y los S/ 146,678.00 registrados. El posible ajuste hacia S/ 110,000.00 **no** se aplica proporcionalmente sin autorización expresa; puede marcarse con `confirmado = 0` en `asignaciones_metas_objetivos` para visibilidad en diagnósticos.
2. **BKC y JyC**: Pendientes de configuración en `asignaciones_metas_objetivos`; el generador emite diagnóstico `META_PENDING_CONFIGURATION` sin abortar el resto de grupos ni inventar metas.
3. **Reglas de cálculo automático de `SITUACION`**: Se conservan los valores vigentes mientras negocio confirme las reglas de transición automática.

---

## 4. Despliegue y reversión controlada

### Despliegue (previa autorización)

```bash
mysql --defaults-extra-file=/etc/kp-crm-sync/mysql-admin.cnf kp_reportes < sql/migrations/02_asignaciones_v2_schema_and_views.sql
/opt/kp-crm-sync-rust/kp-crm-sync asignaciones-v2 --dry-run --periodo 202612
/opt/kp-crm-sync-rust/kp-crm-sync asignaciones-v2 --apply --periodo 202612
```

### Reversión

- La migración es estrictamente aditiva y no elimina columnas históricas de `asignaciones`, por lo que revertir las vistas a su definición previa y conservar los datos existentes no provoca pérdida de información.
