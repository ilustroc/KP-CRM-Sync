# Guía de Despliegue en Producción — KP CRM Sync V3

## 1. Requisitos del Servidor Destino (VPS DigitalOcean)

- **Sistema Operativo**: Ubuntu 24.04 LTS x86_64.
- **Hardware**: 1 vCPU, 2 GB RAM, 2 GB Swap, 48 GB SSD.
- **Bases de datos en VPS**: MySQL 8.0.46 con bases `kp_crm_replica`, `kp_control` y `kp_reportes`.
- **Túnel SSH activo**: Servicio `kp-hostinger-tunnel.service` mapeando el puerto `13306` local hacia MariaDB de Hostinger.
- **Usuario de ejecución**: Usuario de sistema sin privilegios `kp-sync`.

## 2. Preparación de Directorios y Permisos

En el VPS, ejecutar como `root` o con `sudo`:

```bash
# 1. Crear usuario y grupo de sistema sin shell interactiva
id -u kp-sync &>/dev/null || useradd -r -s /bin/false kp-sync

# 2. Crear directorios de binario, configuración y logs
mkdir -p /opt/kp-crm-sync-v3
mkdir -p /etc/kp-crm-sync
mkdir -p /var/log/kp-crm-sync

# 3. Asignar permisos al usuario de sincronización
chown -R kp-sync:kp-sync /opt/kp-crm-sync-v3
chown -R kp-sync:kp-sync /var/log/kp-crm-sync
chmod 750 /etc/kp-crm-sync
```

## 3. Instalación del Binario Compilado

El binario de Rust se compila previamente en la máquina de desarrollo o GitHub Actions para evitar saturar la CPU y memoria del VPS durante el despliegue:

```bash
# Copiar binario a la ruta del sistema
cp kp-crm-sync /usr/local/bin/kp-crm-sync
chmod 755 /usr/local/bin/kp-crm-sync

# Validar versión
/usr/local/bin/kp-crm-sync --version
```

## 4. Configuración del Entorno de Producción

Crear el archivo `/etc/kp-crm-sync/kp-crm-sync.env`:

```ini
KP_SYNC_PROTOCOL=v3
KP_SYNC_ENVIRONMENT=production
KP_SYNC_ALLOW_APPLY=true
RUST_LOG=info
KP_SYNC_LOG_FORMAT=text
# Periodo activo calculado automáticamente en America/Lima (UTC-5), sin fecha fija
# KP_SYNC_PERIODO_ACTIVO=
# KP_SYNC_ENABLED_PERIODS=
KP_SYNC_REPORT_MODE=incremental
KP_SYNC_EXECUTE_REPORTS=true

# Conexión origen a través del túnel SSH local
KP_SYNC_SOURCE_URL=mysql://u480021566_sync_user:PASSWORD_HOSTINGER@127.0.0.1:13306/u480021566_kpinvest_bd
KP_SYNC_SOURCE_MAX_CONNECTIONS=5
KP_SYNC_SOURCE_MIN_CONNECTIONS=1
KP_SYNC_SOURCE_TIMEOUT_SECS=30

# Conexión destino en MySQL VPS (usar cuenta con permisos acotados, NO root)
KP_SYNC_TARGET_URL=mysql://kp_sync_v3:PASSWORD_VPS_MYSQL@127.0.0.1:3306/kp_crm_replica
KP_SYNC_TARGET_MAX_CONNECTIONS=8
KP_SYNC_TARGET_MIN_CONNECTIONS=2
KP_SYNC_TARGET_TIMEOUT_SECS=30

KP_SYNC_CONTROL_DB=kp_control
KP_SYNC_REPORTS_DB=kp_reportes

KP_SYNC_BATCH_SIZE=500
KP_SYNC_MAX_BUDGET_SECS=600
KP_SYNC_RETRY_ATTEMPTS=3
KP_SYNC_RETRY_BACKOFF_MS=500

KP_SYNC_ENABLED_TABLES=asignar_clientes,clientes_cuentas,users
```

Asegurar permisos estrictos en las credenciales:
```bash
chown root:kp-sync /etc/kp-crm-sync/kp-crm-sync.env
chmod 640 /etc/kp-crm-sync/kp-crm-sync.env
```

## 5. Verificación Previa (Pre-flight Doctor)

Antes de activar cualquier temporizador o servicio continuo, ejecutar el diagnóstico de solo lectura:

```bash
sudo -u kp-sync /usr/local/bin/kp-crm-sync doctor
```

El diagnóstico validará:
1. Conexión y versión de MariaDB Hostinger por el túnel 13306.
2. Conexión y versión de MySQL VPS.
3. Existencia de todas las tablas en `kp_crm_replica`.
4. Estructura de auditoría e idempotencia en `kp_control`.
5. Cola CDC `crm_sync_dirty` en origen.

## 6. Prueba en Modo Simulación (`--dry-run`)

Realizar una prueba de sincronización que lea los pendientes sin escribir en la réplica ni confirmar en Hostinger:

```bash
sudo -u kp-sync /usr/local/bin/kp-crm-sync sync --dry-run
```

Verificar que el resumen reporte la lectura correcta de pendientes sin errores de conexión.

## 7. Configuración de systemd

Copiar los archivos de servicio y temporizador independientes:

```bash
cp deploy/systemd/kp-crm-sync-v3.service /etc/systemd/system/
cp deploy/systemd/kp-crm-sync-v3.timer /etc/systemd/system/

systemctl daemon-reload
```

## 8. Transición, Temporizador Cada 5 Minutos (sin Solapamiento) y Rollback a Python

El servicio [`deploy/systemd/kp-crm-sync-v3.service`](../deploy/systemd/kp-crm-sync-v3.service) (`Type=oneshot` + `flock -E 0 -n /run/kp-crm-sync/kp-crm-sync-v3.lock` + `DistributedSyncLock`) y el temporizador [`deploy/systemd/kp-crm-sync-v3.timer`](../deploy/systemd/kp-crm-sync-v3.timer) (`OnCalendar=*:0/5`) ejecutan la sincronización CDC-16 y los reportes incrementales cada **5 minutos** garantizando ausencia total de solapamiento.

Para garantizar que el sincronizador Python V2.1 y Rust V3 no compitan por la réplica, manteniendo Python V2.1 instalado y disponible para rollback inmediato:

```bash
# 1. Pausar temporizador Python V2.1 (sin desinstalarlo, conservando rollback)
systemctl stop kp-crm-sync.timer
systemctl disable kp-crm-sync.timer

# 2. Ejecutar una primera pasada manual con --apply
sudo -u kp-sync /usr/local/bin/kp-crm-sync sync --apply --run-reports

# 3. Habilitar y arrancar el temporizador Rust V3 cada 5 minutos
systemctl enable kp-crm-sync-v3.timer
systemctl start kp-crm-sync-v3.timer

# 4. Verificar estado del temporizador
systemctl list-timers --all | grep kp-crm-sync
systemctl status kp-crm-sync-v3.timer

# Rollback inmediato a Python V2.1 en caso necesario:
# bash deploy/scripts/rollback-to-python.sh
```

## 9. Entorno Piloto Candidato CDC-16 (`kp_crm_replica_v16_test`)

Para validar la fase `RUST-16` (16 tablas / 194 columnas) sin interferir con el piloto histórico de 3 tablas (`kp_crm_replica_v3_test`) ni con Python V2.1 (`kp_crm_replica`):

1. Provisionar en MySQL destino los esquemas aislados:
   - [`sql/pilot_v16/01_pilot_v16_target_schema.sql`](../sql/pilot_v16/01_pilot_v16_target_schema.sql) (`kp_crm_replica_v16_test`)
   - [`sql/pilot_v16/02_pilot_v16_control_schema.sql`](../sql/pilot_v16/02_pilot_v16_control_schema.sql) (`kp_control_v16_test`)
   - [`sql/pilot_v16/03_pilot_v16_grants.sql`](../sql/pilot_v16/03_pilot_v16_grants.sql) (usuario acotado `kp_sync_pilot_v16`)
2. Utilizar [`../.env.pilot16.example`](../.env.pilot16.example) (`KP_SYNC_PROTOCOL=v3`, `KP_SYNC_EXECUTE_REPORTS=false`).
3. Ejecutar `bootstrap --dry-run`, luego `bootstrap --apply`, y finalmente `sync --apply` / `reconcile --repair`.
4. Para revertir por completo el piloto candidato v16 sin afectar otros esquemas, ejecutar [`sql/pilot_v16/04_pilot_v16_rollback.sql`](../sql/pilot_v16/04_pilot_v16_rollback.sql) (y en origen, si aplica al entorno de pruebas, [`sql/contracts/cdc16_source_v3_rollback.sql`](../sql/contracts/cdc16_source_v3_rollback.sql)).

## 10. Instalación VPS de Reportes Incrementales (`kp_reportes_v16_test`, Permisos Mínimos)

Para probar la actualización incremental de `NUEVO_GESTOR` en el entorno piloto `pilot_v16` sin tocar `kp_crm_replica`, `kp_control`, `kp_reportes` ni `kp_crm_replica_v3_test`:

1. Cargar únicamente el esquema y procedimientos sintéticos de reportes piloto:
   - [`sql/reports_v16/01_lab_reports_schema.sql`](../sql/reports_v16/01_lab_reports_schema.sql) (`kp_reportes_v16_test`)
   - [`sql/reports_v16/02_sp_refresh_nuevo_gestor_lab.sql`](../sql/reports_v16/02_sp_refresh_nuevo_gestor_lab.sql) (`sp_refresh_nuevo_gestor`)
   - [`sql/reports_v16/03_sp_refresh_nuevo_gestor_incremental.sql`](../sql/reports_v16/03_sp_refresh_nuevo_gestor_incremental.sql) (`sp_refresh_nuevo_gestor_incremental`)
2. Generar una contraseña aleatoria robusta y provisionar el usuario acotado exclusivamente a `127.0.0.1` y `localhost` usando [`sql/reports_v16/05_vps_reports_grants.sql`](../sql/reports_v16/05_vps_reports_grants.sql) (**no** ejecutar `04_lab_reports_grants.sql` en el VPS):

```bash
PASS_REP="$(openssl rand -base64 32)"
sed "s|<PASSWORD_REPORTES_V16_SEGURO>|${PASS_REP}|g" sql/reports_v16/05_vps_reports_grants.sql | mysql -u root -p
```

3. Verificar ausencia de cuentas `@'%'` y ausencia de permisos sobre esquemas productivos:

```sql
SELECT user, host FROM mysql.user WHERE user = 'kp_sync_reports_v16';
SHOW GRANTS FOR 'kp_sync_reports_v16'@'127.0.0.1';
```

4. Almacenar la URL de conexión en un secreto protegido por `systemd` (`CREDENTIALS_DIRECTORY`) o fichero `chmod 600` perteneciente a `kp-sync`:

```dotenv
KP_SYNC_PROTOCOL=v3
KP_SYNC_ENVIRONMENT=pilot_v16
KP_SYNC_TARGET_SCHEMA=kp_crm_replica_v16_test
KP_SYNC_CONTROL_DB=kp_control_v16_test
KP_SYNC_REPORTS_DB=kp_reportes_v16_test
KP_SYNC_ALLOW_APPLY=false
KP_SYNC_EXECUTE_REPORTS=false
```

5. Ejecutar primero simulación (sin modificar cola ni recuperar huérfanas) y habilitar aplicación solo de forma puntual y explícita para el subcomando `reports --apply` (el periodo activo se determina automáticamente vía `America/Lima`):

```bash
# Simulación de solo lectura sobre la cola
sudo -u kp-sync /usr/local/bin/kp-crm-sync reports --dry-run

# Aplicación explícita (requiere esquemas pilot_v16 exactos + ambos flags)
sudo -u kp-sync KP_SYNC_ALLOW_APPLY=true KP_SYNC_EXECUTE_REPORTS=true \
  /usr/local/bin/kp-crm-sync reports --apply
```

Nota: `sync --apply` mantiene los reportes automáticos deshabilitados por defecto (`KP_SYNC_EXECUTE_REPORTS=false`, `--run-reports` apagado). Además, `sp_refresh_nuevo_gestor_incremental` evalúa excepciones únicamente sobre el subconjunto de grupos afectados, aplica los cambios válidos y persiste las excepciones en `crm_sync_reportes_pendientes` (`estado = 'deferred'`) para revisión y reintento; véase [`docs/reports-incremental-architecture.md`](reports-incremental-architecture.md).
