# Políticas y Controles de Seguridad — KP CRM Sync V3

## 1. Principio de Menor Privilegio (Least Privilege)

El motor de sincronización nunca utiliza el usuario `root` de MySQL ni permisos de superusuario.

### Permisos en Origen (MariaDB Hostinger):
- `SELECT` sobre tablas autorizadas del CRM (`asignar_clientes`, `clientes_cuentas`, `users`, etc.).
- `SELECT`, `DELETE` sobre la tabla de cola `crm_sync_dirty`.
- **PROHIBIDO**: Permisos de `INSERT`, `UPDATE`, `DROP`, `ALTER` sobre las tablas de negocio del CRM.

```sql
-- Usuario recomendado en MariaDB Hostinger
CREATE USER 'kp_sync_reader'@'%' IDENTIFIED BY 'STRONG_SECRET_PASSWORD';
GRANT SELECT ON u480021566_kpinvest_bd.asignar_clientes TO 'kp_sync_reader'@'%';
GRANT SELECT ON u480021566_kpinvest_bd.clientes_cuentas TO 'kp_sync_reader'@'%';
GRANT SELECT ON u480021566_kpinvest_bd.users TO 'kp_sync_reader'@'%';
GRANT SELECT, DELETE ON u480021566_kpinvest_bd.crm_sync_dirty TO 'kp_sync_reader'@'%';
FLUSH PRIVILEGES;
```

### Permisos en Destino (MySQL VPS):
- Privilegios sobre la réplica `kp_crm_replica`: `SELECT`, `INSERT`, `UPDATE`, `DELETE`.
- Privilegios sobre la auditoría y control `kp_control`: `SELECT`, `INSERT`, `UPDATE`, `DELETE`.
- Privilegios sobre reportes `kp_reportes`: `EXECUTE` (para stored procedures) y `SELECT`.
- **PROHIBIDO**: Modificar bases `kp_bronze`, `kp_silver`, `kp_gold` o `kpinvest_konnexia`.

## 2. Exclusión Estricta de Credenciales y Secretos de Autenticación

El CRM Laravel almacena en la tabla `users` campos críticos de autenticación. El motor KP CRM Sync V3 excluye explícitamente estas columnas en `src/domain/table.rs`:

```rust
Self::Users => &[
    "id",
    "name",
    "email",
    "role",
    "supervisor_id",
    "email_verified_at",
    "active",
    "is_active",
    "created_at",
    "updated_at",
],
// `password` y `remember_token` NO ESTÁN INCLUIDOS
```

Cualquier consulta generada por el motor utiliza exclusivamente la lista blanca de columnas autorizadas. Nunca se emite `SELECT *` de forma indiscriminada.

## 3. Prevención de Inyecciones SQL

Todas las operaciones de lectura, inserción, actualización y borrado utilizan consultas preparadas y parametrizadas mediante `sqlx::query` con parámetros vinculados (`?`). No se realiza interpolación manual ni concatenación de valores de entrada en sentencias SQL.

## 4. Gestión Segura de Credenciales y systemd LoadCredential

El motor es compatible nativamente con la funcionalidad de inyección segura de credenciales de systemd `LoadCredential`:
- Si la variable de entorno `CREDENTIALS_DIRECTORY` está presente, el sistema lee las contraseñas directamente desde archivos temporales en memoria (`tmpfs`) creados por systemd con permisos 0400.
- Si no está presente, utiliza variables de entorno o archivos `.env` protegidos (640).
- La representación `Debug` de la configuración (`AppConfig`) enmascara automáticamente todas las URLs de conexión y secretos para impedir su fuga en trazas y volcados de error.

## 5. Protección de Entornos para Operaciones de Escritura

El modo `--apply` cuenta con doble barrera de protección:
1. Argumento de línea de comandos explícito `--apply` (por defecto todas las ejecuciones operan en simulación `--dry-run`).
2. Variable de entorno `KP_SYNC_ALLOW_APPLY=true`. Si el entorno está configurado como `production` y la variable no está explícitamente en `true`, el motor aborta antes de abrir cualquier transacción de escritura.

## 6. Aislamiento del Proceso en Linux (Systemd Hardening)

El servicio `kp-crm-sync-v3.service` implementa directivas avanzadas de aislamiento:
- `ProtectSystem=strict`: El sistema de archivos del sistema operativo es de solo lectura.
- `ProtectHome=true`: Sin acceso a carpetas personales de usuarios.
- `PrivateTmp=true`: `/tmp` privado y efímero.
- `NoNewPrivileges=true`: Impide escalamiento de privilegios vía SUID.
- `MemoryMax=512M` y `CPUQuota=85%`: Protege contra agotamiento de recursos en el VPS.
