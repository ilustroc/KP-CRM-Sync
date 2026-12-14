# Manual de Recuperación ante Desastres y Fallos — KP CRM Sync V3

## 1. Matriz de Resiliencia y Recuperación

| Escenario de Falla | Comportamiento del Motor Rust | Mecanismo de Recuperación |
|---|---|---|
| **Fallo antes del COMMIT en destino** | La transacción en MySQL se cancela automáticamente (`ROLLBACK`). Ningún registro en Hostinger es confirmado. | El siguiente ciclo de sincronización vuelve a leer los mismos eventos pendientes de `crm_sync_dirty`. Cero pérdida y cero corrupción. |
| **Fallo después del COMMIT y antes del ACK en Hostinger** | Los datos ya están consolidados en la réplica y registrados en `kp_control.crm_sync_cdc_revisions`, pero el evento sigue en `crm_sync_dirty`. | Al inicio de cada ejecución, `SyncEngine` consulta `AuditLogger::get_unconfirmed_revisions` y envía el ACK a Hostinger inmediatamente sin volver a insertar en la réplica ni duplicar auditoría. |
| **Modificación concurrente de una fila durante el ciclo** | En Hostinger la fila cambia y genera un nuevo `revision_id` mientras el VPS procesaba la revisión anterior. | El ACK utiliza `WHERE id = ? AND revision_id = ?`. Como la revisión ya no coincide, el `DELETE` afecta 0 filas, preservando el nuevo cambio pendiente para el siguiente ciclo. |
| **Pérdida de conexión al origen (Hostinger o Túnel SSH)** | Las consultas fallan con timeout configurado. El motor no abre transacciones de escritura en MySQL. | Se registra el fallo en logs y en `crm_sync_runs` con estado `failed`. La réplica permanece intacta. Protección anti-borrado previene falsos borrados en reconciliación. |
| **Pérdida de conexión al destino (MySQL VPS)** | La transacción no puede realizar `COMMIT`. El motor aborta inmediatamente sin enviar ningún ACK a Hostinger. | Los eventos permanecen intactos en `crm_sync_dirty` para cuando el servicio MySQL se restablezca. |
| **Fallo durante la actualización de reportes (`sp_refresh_nuevo_gestor`)** | La réplica ya quedó actualizada, pero el reporte falló (por ejemplo, bloqueo de tabla en reportes). La tarea queda registrada en `kp_control.crm_sync_reportes_pendientes` con estado `pending`/`failed`. | En la siguiente ejecución, el motor procesa automáticamente la cola de reportes pendientes incluso si no existen nuevos cambios CDC en origen. |
| **Proceso anterior no liberó el bloqueo por caída abrupta (SIGKILL)** | El bloqueo a nivel de sesión MySQL se libera automáticamente al cerrarse el socket. | La nueva ejecución adquiere `GET_LOCK` y reemplaza el registro en `kp_control.crm_sync_locks`. |

## 2. Procedimiento Manual de Recuperación de Cola de Reportes

Si por algún mantenimiento prolongado en la base de reportes quedaron tareas acumuladas:

```bash
# Ejecutar verificación de estado para ver cuántos reportes están pendientes
/usr/local/bin/kp-crm-sync status

# Ejecutar sincronización forzando procesamiento de reportes
/usr/local/bin/kp-crm-sync sync --apply --run-reports
```

## 3. Procedimiento de Reconciliación tras Caída Catastrófica

Si existió una desincronización manual o intervención directa en la réplica:

```bash
# 1. Simulación para diagnosticar discrepancias (sin modificar nada)
/usr/local/bin/kp-crm-sync reconcile --dry-run --tables asignar_clientes,clientes_cuentas

# 2. Aplicación protegida de diferencias detectadas
/usr/local/bin/kp-crm-sync reconcile --apply --tables asignar_clientes,clientes_cuentas

# 3. Forzar refresco de reportes para el periodo activo
/usr/local/bin/kp-crm-sync sync --apply --run-reports
```

## 4. Procedimiento de Rollback Inmediato a Python V2.1

Si se requiere retornar inmediatamente a la versión Python anterior, ejecutar el script preparado:

```bash
sudo /opt/kp-crm-sync-v3/deploy/scripts/rollback-to-python.sh
```

El script se encargará de:
1. Detener y deshabilitar `kp-crm-sync-v3.timer` y `kp-crm-sync-v3.service`.
2. Terminar procesos residuales.
3. Liberar el bloqueo `kp_crm_sync_lock` en MySQL.
4. Reactivar y arrancar `kp-crm-sync.timer` de Python.
