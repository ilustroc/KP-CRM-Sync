# Guía para Agentes de IA — Repositorio KP-CRM-Sync

Bienvenido al repositorio **KP-CRM-Sync**. Este documento establece las normas arquitectónicas, reglas de negocio y restricciones técnicas para cualquier agente de inteligencia artificial que colabore en este proyecto.

---

## 1. Contexto del Negocio y Arquitectura

- **Objetivo**: KP CRM Sync V3 es el motor de replicación incremental y reconciliación entre el CRM Laravel desplegado en Hostinger (MariaDB) y una réplica MySQL 8.0 en un VPS DigitalOcean (1 vCPU, 2 GB RAM).
- **Lenguaje**: Rust (edición 2021, compatible con versión estable).
- **Repositorio Laravel relacionado**: `C:\GitHub\kpinvest-crm-app`.
  - **REGLA ESTRICTA**: El repositorio Laravel es **SOLO LECTURA** para este agente. No debes modificar migraciones, modelos ni controladores en `kpinvest-crm-app`. Otro agente especializado está encargado de la captura CDC en Laravel.
- **Acceso a Hostinger**: Hosting compartido sin servicios daemon permanentes. El VPS accede a MariaDB exclusivamente a través de un túnel SSH en `127.0.0.1:13306`.

---

## 2. Reglas Críticas de Integridad y Rendimiento

1. **Memoria y CPU del VPS**: El servidor de destino tiene 1 vCPU y 2 GB de RAM (con buffer pool de 256 MB para MySQL).
   - Nunca introduzcas microservicios pesados, Kafka, RabbitMQ ni servidores HTTP permanentes.
   - Mantén los pools de conexiones reducidos (origen: 5, destino: 8).
   - Utiliza siempre paginación secuencial por clave primaria (`WHERE id > ? ORDER BY id ASC LIMIT ?`).
   - **PROHIBIDO** el uso de `OFFSET` para paginación de tablas grandes.
2. **Seguridad y Confidencialidad**:
   - Nunca repliques `password`, `remember_token`, access tokens ni secretos.
   - Enmascara contraseñas y URLs en todas las estructuras `Debug`.
   - Soporta `CREDENTIALS_DIRECTORY` para compatibilidad con `systemd LoadCredential`.
   - Nunca utilices el usuario `root` de MySQL en producción.
3. **Tipos de Datos y Ceros Iniciales**:
   - `numdoc`, `operacion` y `dni` deben tratarse siempre como texto para preservar los ceros iniciales (e.g., `00123456`).
   - Los montos monetarios deben utilizar `rust_decimal::Decimal`.
4. **Idempotencia Estricta**:
   - Toda revisión procesada debe registrarse en `kp_control.crm_sync_cdc_revisions`.
   - Antes de aplicar un cambio, verifica si la revisión ya fue aplicada (`is_revision_applied`).
   - El `DELETE` de confirmación en `crm_sync_dirty` debe filtrar por `id` y `revision_id`.
   - Nunca envíes confirmación a Hostinger antes de que el `COMMIT` en destino se haya completado.
5. **Reglas de Reportes (`NUEVO_GESTOR`)**:
   - El procedimiento de actualización es `CALL kp_reportes.sp_refresh_nuevo_gestor(202611, 1)`.
   - **NUNCA** modifiques el campo histórico `GESTOR_ASIGNADO`. Solo debe actualizarse `NUEVO_GESTOR`.
   - Excluye gestores operativos no activos: "Cancelados", "Consorcio De Abogados Del Perú", "Recupera Asociados", y carteras "Sembrando".
   - El periodo activo actual es `202611`. Rechaza cualquier ejecución con periodos no autorizados.

---

## 3. Regla Permanente de Flujo Git, Integración y Despliegue

Toda intervención futura de agentes de IA en este repositorio **DEBE** cumplir estrictamente:

1. **Rama de trabajo obligatoria**: Todo desarrollo debe realizarse inicialmente en una rama de trabajo dedicada (nunca desarrollar directamente sobre `main`).
2. **Auditoría previa de Git**: Antes de comenzar cualquier cambio, verificar el estado de Git (`git status`, `git fetch --all`) y las diferencias exactas entre `main`, `origin/main` y las ramas de desarrollo.
3. **Preservación de trabajo existente**: No perder ni sobrescribir modificaciones existentes.
4. **QA obligatorio antes de publicar**: Ejecutar pruebas unitarias, pruebas de integración, análisis estático (`cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`) y compilación (`cargo build --release`).
5. **Documentación completa**: Documentar todas las modificaciones técnicas, migraciones, procedimientos de despliegue y reversión.
6. **Commits descriptivos y publicación**: Realizar commits descriptivos y subir los cambios a GitHub (`git push`).
7. **Integración obligatoria en `main`**: Al finalizar satisfactoriamente las validaciones, integrar los cambios en `main` (vía Pull Request o merge limpio sin reescribir historia) y verificar que `origin/main` contiene la implementación final.
8. **Verificación de CI**: Verificar que GitHub Actions finalice en estado exitoso (`success`).
9. **Prohibiciones estrictas de Git**:
   - **PROHIBIDO** utilizar `git push --force` / `--force-with-lease` sobre ramas compartidas o desactivar protecciones de ramas.
   - **PROHIBIDO** fusionar código con pruebas o checks fallidos.
   - **PROHIBIDO** declarar terminado un proyecto dejando implementaciones validadas únicamente en ramas secundarias sin integrar a `main`.
10. **Bloqueos**: Informar de inmediato cualquier bloqueo técnico o de permisos que impida completar el merge a `main`.
11. **Separación entre GitHub y Producción**: Diferenciar claramente la publicación e integración en GitHub del despliegue en producción. **NUNCA** realizar despliegues productivos sin autorización explícita.

---

## 4. Comandos de Verificación para Agentes

```bash
# Formateo de código
cargo fmt --check

# Análisis estático
cargo clippy --all-targets -- -D warnings

# Pruebas unitarias
cargo test --test unit_tests

# Pruebas de integración
cargo test --test integration_tests -- --test-threads=1

# Compilación de release
cargo build --release
```
