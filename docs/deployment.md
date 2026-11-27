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
KP_SYNC_ENVIRONMENT=production
KP_SYNC_ALLOW_APPLY=true
RUST_LOG=info
KP_SYNC_LOG_FORMAT=text
KP_SYNC_PERIODO_ACTIVO=202611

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

## 8. Transición y Activación del Temporizador Cada 15 Minutos

Para garantizar que el sincronizador Python y Rust no compitan por la réplica:

```bash
# 1. Desactivar temporizador Python anterior
systemctl stop kp-crm-sync.timer
systemctl disable kp-crm-sync.timer

# 2. Ejecutar una primera pasada manual con --apply
sudo -u kp-sync /usr/local/bin/kp-crm-sync sync --apply

# 3. Habilitar y arrancar el temporizador Rust V3
systemctl enable kp-crm-sync-v3.timer
systemctl start kp-crm-sync-v3.timer

# 4. Verificar estado del temporizador
systemctl list-timers --all | grep kp-crm-sync
systemctl status kp-crm-sync-v3.timer
```
