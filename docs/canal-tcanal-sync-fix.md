# Sincronización de `CANAL` y `T_CANAL` en `KP-CRM-Sync` y SPs de `kp_reportes`

## 1. Problema Detectado

Anteriormente:
1. Los procedimientos almacenados `kp_reportes.sp_refresh_nuevo_gestor` y `kp_reportes.sp_refresh_nuevo_gestor_incremental` solo ejecutaban `SET a.NUEVO_GESTOR = c.gestor_nuevo` sin actualizar `CANAL` ni `T_CANAL`.
2. La función Rust `classify_canal_and_t_canal` y la generación mensual `generate_for_period` solo contemplaban `ESCALL`, `BKC` y `JyC` como externos (`OUT`), dejando a gestores externos como `Gisella Gaona` y `Financobro` clasificados erróneamente como `CANAL = 'INTERNO'` y `T_CANAL = 'KP INVEST'`.

## 2. Solución Implementada

### 2.1 Fuente de mapeo mantenible (`asignaciones_catalogo_canales`)
- Se crea la tabla aditiva e idempotente `kp_reportes.asignaciones_catalogo_canales` (PK `ID`, UNIQUE `GESTOR_NORM`, `CANAL ENUM('INTERNO','EXTERNO')`, `T_CANAL ENUM('KP INVEST','OUT','JUDICIAL')`, `ACTIVO`).
- Semilla inicial idempotente (`INSERT IGNORE`):
  - **Externos (`EXTERNO` / `OUT`)**: `ESCALL`, `BKC`, `JyC`, `Financobro`, `Gisella Gaona`.
  - **Judiciales (`INTERNO` / `JUDICIAL`)**: `Alfredo Takach`, `Susana Alvarado`.
  - **Internos (`INTERNO` / `KP INVEST`)**: `BOLSA` (y por defecto todos los asesores internos de KP INVEST).
- No altera `asignaciones_asesores_elegibles` (que sigue gobernando exclusivamente la elegibilidad de metas comerciales) y la usa como segunda fuente de respaldo por periodo antes del fallback determinístico.

### 2.2 Stored Procedures (`sp_refresh_nuevo_gestor` y `sp_refresh_nuevo_gestor_incremental`)
- Migración productiva lista para aplicar en VPS: `sql/migrations/05_catalogo_canales_y_sp_refresh.sql`.
- Espejo de laboratorio actualizado en `sql/reports_v16/02_sp_refresh_nuevo_gestor_lab.sql` y `sql/reports_v16/03_sp_refresh_nuevo_gestor_incremental.sql`.
- En ambos SPs:
  - Se construye el mapa temporal `ng_canal_map` / `ng_inc_canal_map` leyendo primero `asignaciones_catalogo_canales` (`ACTIVO = 1`) y luego `asignaciones_asesores_elegibles` (`PERIODO = p_periodo AND ACTIVO = 1`).
  - Se detectan tanto cambios de `NUEVO_GESTOR` como filas operativas con `CANAL` o `T_CANAL` desincronizados respecto del gestor vigente.
  - Al aplicar (`p_aplicar = 1`), se actualizan atómicamente `NUEVO_GESTOR`, `CANAL` y `T_CANAL` preservando intacto `GESTOR_ASIGNADO`, el registro en `asignaciones_log_gestores` y los 4 controles de totales (`COUNT(*)`, `SUM(FLG_CUENTAS)`, `SUM(DEUDA_CAPITAL)`, `SUM(ACUM_PAGO)`).
  - Elimina alias legacy de mes fijo (`sp_refresh_nuevo_gestor_202612`, `sp_refresh_nuevo_gestor_incremental_202612`) si existieran.

### 2.3 Motor Rust (`KP-CRM-Sync`)
- `src/reports/asignaciones_v2.rs`:
  - `load_canal_catalog` y `resolve_canal_and_t_canal` consultan `asignaciones_catalogo_canales` + `asignaciones_asesores_elegibles` con respaldo determinístico (`classify_canal_and_t_canal`, actualizado para incluir `Financobro` y `Gisella Gaona` en `EXTERNO`/`OUT`).
  - `generate_for_period` sincroniza `CANAL` y `T_CANAL` usando el catálogo mantenible dentro de la misma transacción de apertura.
- `src/reports/executor.rs`:
  - `recalculate_metas_after_gestor_refresh` y su reconciliación de drift usan `load_canal_catalog` + `resolve_canal_and_t_canal` y validan tanto `CANAL` como `T_CANAL`.

---

## 3. Procedimiento de Simulación, Despliegue y Reversión (VPS Producción — Solo con Autorización Explícita)

### 3.1 Preflight y respaldo de SPs actuales
```bash
mysqldump --routines --no-data --no-create-info kp_reportes > /root/backup_sp_kp_reportes_$(date +%F_%H%M).sql
```

### 3.2 Aplicar migración de catálogo y SPs + simulación obligatoria (`p_aplicar = 0`)
```bash
mysql kp_reportes < sql/migrations/05_catalogo_canales_y_sp_refresh.sql

# Simulación obligatoria antes de aplicar:
mysql -e "CALL kp_reportes.sp_refresh_nuevo_gestor(202612, 0);"
```

### 3.3 Aplicación (solo tras validar el resultado de la simulación)
```bash
# 1. Detener timer de sincronización
sudo systemctl stop kp-crm-sync-rust.timer

# 2. Actualizar binario Linux release verificado con SHA-256

# 3. Aplicar reparación/actualización de gestores + CANAL/T_CANAL
mysql -e "CALL kp_reportes.sp_refresh_nuevo_gestor(202612, 1);"

# 4. Verificar que no queden filas inconsistentes en 202612
mysql -e "
SELECT NUEVO_GESTOR, CANAL, T_CANAL, COUNT(*) AS filas
FROM kp_reportes.asignaciones
WHERE PERIODO = 202612
GROUP BY NUEVO_GESTOR, CANAL, T_CANAL
ORDER BY T_CANAL, NUEVO_GESTOR;
"

# 5. Reactivar timer
sudo systemctl start kp-crm-sync-rust.timer
```

### 3.4 Reversión
```bash
sudo systemctl stop kp-crm-sync-rust.timer
mysql kp_reportes < /root/backup_sp_kp_reportes_<TIMESTAMP>.sql
# Restaurar binario anterior y reactivar timer:
sudo systemctl start kp-crm-sync-rust.timer
```
La tabla `asignaciones_catalogo_canales` es puramente aditiva y no afecta el funcionamiento de versiones anteriores.
