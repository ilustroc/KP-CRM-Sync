# Normalización Oficial de `DEPARTAMENTO` y `ZONA` en `kp_reportes`

## 1. Diagnóstico del Origen Actual en el Código

1. **`DEPARTAMENTO`**: en `src/reports/asignaciones_v2.rs` (`AsignacionesV2Generator::run_locked`), la apertura mensual tomaba `MIN(cr.dpto)` directamente desde `kp_crm_replica.clientes_cuentas.dpto`, sin normalización, sin validación contra el catálogo oficial del Perú y sin consultar `kp_gold.search_direcciones`.
2. **`ZONA`**: no se calculaba al abrir el periodo (quedaba `NULL`) y en `enrich_opening_commercial_fields_tx` solo se copiaba `COALESCE(cur.ZONA, prev.ZONA)` desde el periodo anterior, arrastrando vacíos e inconsistencias históricas (por ejemplo, `AYACUCHO` en dos zonas o `LIMA-CALLAO` en cuatro zonas).
3. **Vistas revisadas (cero ruptura de contratos/tipos)**:
   - `vw_asignaciones_powerquery`, `vw_asignaciones_powerquery_vigente`, `vw_asignaciones_actualizadas` y `vw_data_operativa_kp` leen `a.DEPARTAMENTO` y `a.ZONA` directamente desde `kp_reportes.asignaciones` (`VARCHAR(80) NULL`).
   - `vw_base_powerquery` no se define en este repositorio; al leer desde `asignaciones` se beneficia automáticamente sin cambios de contrato.
4. **Origen de `kp_gold.asignacion_mensual_clientes`**:
   - **Confirmado**: `kp_gold.asignacion_mensual_clientes` **NO** se genera ni se escribe en `KP-CRM-Sync`. Proviene de un **proceso ETL externo** que debe corregirse por separado (reutilizando el mismo catálogo oficial `asignaciones_departamentos_zonas` + `asignaciones_departamentos_alias`).

---

## 2. Solución Implementada

### 2.1 Tablas Catálogo (`sql/migrations/06_departamentos_zonas_y_sp_refresh.sql`)
- `kp_reportes.asignaciones_departamentos_zonas`: 25 departamentos oficiales del Perú en mayúsculas sin tildes y su `ZONA` oficial (`NORTE`, `CENTRO`, `SUR`, `ESTE`; `AYACUCHO -> CENTRO`, `CALLAO -> CENTRO`).
- `kp_reportes.asignaciones_departamentos_alias`: tabla mantenible de alias/typos verificados en `202612` (`CUZCO -> CUSCO`, `AANCASH -> ANCASH`, `LIMA-CALLAO -> LIMA`, `PROVINCIA CONSTITUCIONAL DEL CALLAO -> CALLAO`, etc.) con `FK` hacia `asignaciones_departamentos_zonas`.

### 2.2 Prioridad de Fuentes y Manejo de Basura / Extranjeros
1. **Prioridad 1**: `kp_gold.search_direcciones` (más reciente por `documento` según `procedencia_anio DESC, updated_at DESC, address_id DESC`), aplicando la regla de Callao:
   `COALESCE(NULLIF(TRIM(departamento), ''), CASE WHEN UPPER(TRIM(provincia)) = 'CALLAO' THEN 'CALLAO' END)`.
2. **Prioridad 2**: `kp_crm_replica.clientes_cuentas.dpto` normalizado contra `asignaciones_departamentos_alias`.
3. **Prioridad 3**: `kp_reportes.asignaciones.DEPARTAMENTO` actual solo si normaliza a uno de los 25 departamentos oficiales.
4. **Basura no recuperable y ciudades extranjeras**: quedan con `DEPARTAMENTO = NULL` y `ZONA = NULL` en `kp_reportes.asignaciones` para mantener el dominio limpio de 25 departamentos / 4 zonas en PowerQuery sin romper tipos ni filtros (`kp_gold.search_direcciones` conserva el registro extranjero original).
5. **Derivación de `ZONA`**: siempre mediante `LEFT JOIN` a `asignaciones_departamentos_zonas` (se eliminó la herencia ciega `prev.ZONA` en `enrich_opening_commercial_fields_tx`).

### 2.3 Procedimiento Seguro `sp_refresh_departamento_zona` e Integración Rust
- `kp_reportes.sp_refresh_departamento_zona(p_periodo, p_aplicar)`:
  - Bloquea estrictamente periodos históricos (`PERIODO < periodo_activo`).
  - Usa lock cooperativo `kp_reportes_asignaciones_carga`, transacción y validación de totales (`COUNT(*)`, `SUM(FLG_CUENTAS)`, `SUM(DEUDA_CAPITAL)`, `SUM(ACUM_PAGO)`).
  - En modo simulación (`p_aplicar = 0`) reporta `TOTAL_FILAS_PERIODO`, `CAMBIOS_DETECTADOS`, `NULL_COMPLETADOS`, `SUCIOS_CORREGIDOS`, `PASAN_A_CALLAO`, `ZONAS_VACIAS_CORREGIDAS`, `ZONAS_INCONSISTENTES_CORREGIDAS` y `ACTUALIZADOS = 0`.
- En Rust (`src/reports/asignaciones_v2.rs`): `AsignacionesV2Generator::run_locked` ejecuta `normalize_departamento_and_zona_tx` dentro de la transacción de carga del periodo activo.

---

## 3. Comandos de Simulación (`p_aplicar = 0`), Aplicación y Reversión en Producción (VPS)

> **IMPORTANTE**: Ejecutar primero la simulación (`p_aplicar = 0`) y revisar sus contadores y el caso testigo `00880847` antes de autorizar `p_aplicar = 1`.

```bash
# 1. Instalar catálogo, tabla de alias y SP (aditivo, no modifica asignaciones)
mysql kp_reportes < sql/migrations/06_departamentos_zonas_y_sp_refresh.sql

# 2. Simulación obligatoria sobre 202612 (p_aplicar = 0, sin escrituras)
mysql -e "CALL kp_reportes.sp_refresh_departamento_zona(202612, 0);"

# 3. Preview puntual del caso testigo 00880847 (solo lectura)
mysql -e "
SELECT a.ID, a.DOCUMENTO, a.DEPARTAMENTO AS dpto_actual, a.ZONA AS zona_actual,
       (SELECT COALESCE(NULLIF(TRIM(sd.departamento), ''), CASE WHEN UPPER(TRIM(sd.provincia))='CALLAO' THEN 'CALLAO' END)
        FROM kp_gold.search_direcciones sd
        WHERE sd.documento = a.DOCUMENTO
        ORDER BY (sd.procedencia_anio IS NULL), sd.procedencia_anio DESC, (sd.updated_at IS NULL), sd.updated_at DESC, sd.address_id DESC
        LIMIT 1) AS dpto_p1_gold
FROM kp_reportes.asignaciones a
WHERE a.PERIODO = 202612 AND a.DOCUMENTO = '00880847';
"

# 4. Aplicación (solo tras aprobar los resultados de la simulación)
# Respaldo liviano de DEPARTAMENTO/ZONA del periodo activo para rollback rápido:
mysql -e "SELECT ID, PERIODO, DOCUMENTO, DEPARTAMENTO, ZONA FROM kp_reportes.asignaciones WHERE PERIODO = 202612" > /root/backup_dpto_zona_202612_$(date +%F_%H%M).tsv
mysql -e "CALL kp_reportes.sp_refresh_departamento_zona(202612, 1);"

# 5. Verificación post-aplicación del testigo 00880847 y distribución por ZONA
mysql -e "SELECT ID, DOCUMENTO, DEPARTAMENTO, ZONA FROM kp_reportes.asignaciones WHERE PERIODO = 202612 AND DOCUMENTO = '00880847';"
mysql -e "SELECT ZONA, DEPARTAMENTO, COUNT(*) AS filas FROM kp_reportes.asignaciones WHERE PERIODO = 202612 GROUP BY ZONA, DEPARTAMENTO ORDER BY ZONA, DEPARTAMENTO;"
```
