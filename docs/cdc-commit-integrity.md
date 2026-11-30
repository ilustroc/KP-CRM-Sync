# Integridad referencial por commit (piloto V3)

## Causa de INT-01

`crm_sync_dirty` se lee por páginas ordenadas por fecha, pero una página no es
una frontera transaccional del dominio. El consumidor anterior convertía la
página a un `HashMap` y aplicaba ese mapa en orden no determinista. Con
`batch-size=1`, una asignación podía confirmar `cliente_cuenta_id=5` antes de
que la cuenta 5 se insertara en la réplica.

## Unidad de aplicación

La lectura continúa siendo paginada y usa un único snapshot `REPEATABLE READ`
del origen. Dentro de ese snapshot el consumidor amplía la página con las
revisiones pendientes reales de padres referidos por `asignar_clientes`.
Para una eliminación de `users` o `clientes_cuentas`, usa las referencias
existentes en destino para ejecutar el mismo `ON DELETE SET NULL` en SQL antes
de borrar el padre. Esto cubre todas las referencias reales sin cargar IDs
hijos en memoria ni confirmar sus revisiones; las revisiones CDC hijas siguen
pendientes y se auditan/ACKean individualmente. Las operaciones se ordenan
padre→hijo para insert/update e hijo→padre para delete. Antes de cada commit se
validan las cuatro referencias (`cliente_cuenta_id`, solicitante, asesor y
aprobador); una violación revierte toda la transacción y no emite ACK.

La expansión de padres sigue limitada a las referencias de la página; la
propagación de borrados se resuelve dentro de MySQL, con memoria Rust constante.
El presupuesto temporal se evalúa entre commits, por lo que cada commit previo
es válido y las páginas pendientes se conservan para la siguiente ejecución.

## ACK, NoOp y recuperación

La revisión y cualquier auditoría se guardan en la misma transacción que la
réplica. Sólo después del commit se ejecuta `crm_sync_ack_v1`. `NO_OP` queda en
`crm_sync_cdc_revisions` con `accion=NO_OP`, `applied_run_id`, epoch y estado
de ACK; no crea `crm_sync_cambios` ni tareas de reportes. Una caída entre
commit y ACK se recupera de esa tabla. Las ejecuciones `running` de más de 30
minutos se cierran como `failed` al inicio de la siguiente ejecución, sin
interferir con el advisory lock.

## FKs físicas

No se habilitan automáticamente. Son una defensa adicional útil después de
validar que la réplica piloto no tiene históricos huérfanos, pero no reemplazan
el ordenamiento, la expansión de dependencias ni el ACK posterior al commit.
La migración piloto deja índices de apoyo y la validación explícita es la
protección obligatoria. Añadir FKs debe ser una decisión operativa posterior,
con `ON DELETE SET NULL` idéntico al origen y una revisión de datos previa.

## Migración piloto

Ejecutar manualmente `sql/pilot/04_pilot_v3_integrity_and_contract_migration.sql`
en `kp_crm_replica_v3_test`/`kp_control_v3_test` con backup. No borra ni
recrea bases. Hace `asignar_clientes.name` nullable y permite `NO_OP` en el
registro de revisiones.

## Inyección determinista REC-01

El feature de compilación `test-fault-injection` no forma parte del binario
release. Sólo un binario construido explícitamente con ese feature interpreta
`KP_SYNC_TEST_FAULT_POINT`: `before_target_commit`,
`after_target_commit_before_ack` o `after_ack_before_local_resolution`.
Así una variable de entorno no puede activar una interrupción en producción.
Las pruebas de recuperación deben ejecutar una segunda sincronización sin el
feature/variable y comprobar la revisión, el ACK y la auditoría persistida.
