use thiserror::Error;

#[allow(dead_code)]
#[derive(Error, Debug)]
pub enum SyncAppError {
    #[error("Error de configuración: {0}")]
    Config(#[from] ConfigError),

    #[error("Error de base de datos: {0}")]
    Database(#[from] DatabaseError),

    #[error("Error de CDC: {0}")]
    Cdc(#[from] CdcError),

    #[error("Error de sincronización: {0}")]
    Sync(#[from] SyncError),

    #[error("Error de reconciliación: {0}")]
    Reconciliation(#[from] ReconciliationError),

    #[error("Error en procesamiento de reportes: {0}")]
    Report(#[from] ReportError),

    #[error("Error de bloqueo/concurrencia: {0}")]
    Lock(#[from] LockError),

    #[error("Error de E/S o sistema: {0}")]
    Io(#[from] std::io::Error),

    #[error("Error interno no clasificado: {0}")]
    Internal(String),
}

#[derive(Error, Debug)]
pub enum ConfigError {
    #[error("Variable de entorno requerida no encontrada: {0}")]
    MissingVariable(String),

    #[error("Clave de configuración requerida no encontrada: {0}")]
    MissingKey(String),

    #[error("Valor de configuración inválido para '{key}': {message}")]
    InvalidValue { key: String, message: String },

    #[error("Identificador SQL inválido '{identifier}': sólo se permiten letras, números y guión bajo (máximo 64 caracteres)")]
    InvalidIdentifier { identifier: String },

    #[error(
        "Base de datos de origen no autorizada '{db_name}'. Bases autorizadas: {authorized:?}"
    )]
    UnauthorizedSourceDatabase {
        db_name: String,
        authorized: Vec<String>,
    },

    #[error("Operación --apply rechazada: Entorno no autorizado o flag KP_SYNC_ALLOW_APPLY=false")]
    ApplyNotAllowed,

    #[error("Configuración de piloto inválida: {message}")]
    PilotMisconfigured { message: String },

    #[error("Error leyendo directorio de credenciales systemd: {0}")]
    CredentialsDirError(String),
}

#[derive(Error, Debug)]
pub enum DatabaseError {
    #[error("Error conectando a '{target}': {source}")]
    ConnectionFailed { target: String, source: sqlx::Error },

    #[error("Error ejecutando consulta en '{target}': {source}")]
    QueryFailed { target: String, source: sqlx::Error },

    #[error("Error en transacción de '{target}': {source}")]
    TransactionError { target: String, source: sqlx::Error },

    #[error("Tabla requerida '{table}' no existe en '{target}'")]
    TableNotFound { target: String, table: String },

    #[error("Columna requerida '{column}' no encontrada en tabla '{table}' de '{target}'")]
    ColumnNotFound {
        target: String,
        table: String,
        column: String,
    },

    #[error("Timeout alcanzado ({timeout_secs}s) operando contra '{target}'")]
    Timeout { target: String, timeout_secs: u64 },
}

#[derive(Error, Debug)]
pub enum CdcError {
    #[error("Error leyendo registros dirty de origen: {0}")]
    ReadFailed(String),

    #[error("Estado CDC no encontrado en crm_sync_state id=1")]
    StateMissing,

    #[error("Captura CDC inactiva en origen (capture_active = 0)")]
    CaptureInactive,

    #[error("No existe un baseline ni época válida en el VPS (crm_sync_state_local vacío). Ejecute 'bootstrap' antes de iniciar la sincronización CDC.")]
    BaselineMissing,

    #[error("Discrepancia o rotación de época detectada (origen: {source_epoch}, local: {local_epoch}). Se requiere reconciliación completa")]
    EpochMismatch {
        source_epoch: String,
        local_epoch: String,
    },

    #[error("Revisión ya no es válida o fue modificada concurrentemente: tabla {table}, id {row_id}, revision {revision}")]
    RevisionChanged {
        table: String,
        row_id: String,
        revision: String,
    },

    #[error("Fallo al confirmar revisiones en origen: {0}")]
    AckFailed(String),

    #[error("Contrato CDC no compatible: {0}")]
    IncompatibleContract(String),
}

#[allow(dead_code)]
#[derive(Error, Debug)]
pub enum SyncError {
    #[error("Presupuesto de ejecución excedido ({max_budget_secs}s)")]
    BudgetExceeded { max_budget_secs: u64 },

    #[error("Fila referenciada no encontrada para clave foránea en tabla '{table}': {details}")]
    ForeignKeyMissing { table: String, details: String },

    #[error("Conflicto de idempotencia en tabla '{table}', fila '{row_id}'")]
    IdempotencyConflict { table: String, row_id: String },

    #[error("Error aplicando lote de {batch_size} registros en tabla '{table}': {reason}")]
    BatchApplyFailed {
        table: String,
        batch_size: usize,
        reason: String,
    },

    #[error("Error en validación de integridad referencial de baseline: {0}")]
    IntegrityValidationFailed(String),

    #[error("Error en bootstrap: {0}")]
    BootstrapFailed(String),
}

#[allow(dead_code)]
#[derive(Error, Debug)]
pub enum ReconciliationError {
    #[error("Fallo en streaming de tabla '{table}' desde fila {last_id}: {source}")]
    StreamingFailed {
        table: String,
        last_id: u64,
        source: sqlx::Error,
    },

    #[error("Lectura de origen incompleta para tabla '{table}'. Protección anti-borrado masivo activada")]
    IncompleteSourceRead { table: String },

    #[error("Discrepancia en cálculo de hash para fila {row_id} en tabla '{table}'")]
    HashMismatch { table: String, row_id: String },
}

#[allow(dead_code)]
#[derive(Error, Debug)]
pub enum ReportError {
    #[error("Periodo {0} no está habilitado para actualización")]
    UnauthorizedPeriod(u32),

    #[error("Periodo histórico {period} bloqueado: el periodo vigente en America/Lima es {current_period}")]
    HistoricalPeriodBlocked { period: u32, current_period: u32 },

    #[error("El periodo vigente {period} aún no está publicado en asignaciones o falta su tabla de exclusiones")]
    ActivePeriodUnpublished { period: u32 },

    #[error("Fallo ejecutando stored procedure '{procedure}': {source}")]
    ProcedureExecutionFailed {
        procedure: String,
        source: sqlx::Error,
    },

    #[error("Fallo registrando reporte pendiente: {0}")]
    QueueFailed(String),

    #[error("Periodo {0} inválido (formato esperado YYYYMM)")]
    InvalidPeriod(u32),

    #[error("Error ejecutando generador de reportes: {0}")]
    ExecutionFailed(String),

    #[error("Datos inválidos en auditoría de cambios ({tabla}, fila '{fila_id}', columna '{column}'): {details}")]
    InvalidAuditScope {
        tabla: String,
        fila_id: String,
        column: String,
        details: String,
    },
}

#[allow(dead_code)]
#[derive(Error, Debug)]
pub enum LockError {
    #[error("No se pudo adquirir el bloqueo de sincronización '{lock_name}': otro proceso está en ejecución")]
    AlreadyLocked { lock_name: String },

    #[error("Error liberando el bloqueo '{lock_name}': {reason}")]
    ReleaseFailed { lock_name: String, reason: String },

    #[error("Fallo en heartbeat del bloqueo '{lock_name}': {reason}")]
    HeartbeatFailed { lock_name: String, reason: String },

    #[error("La conexión que mantenía el bloqueo exclusivo '{lock_name}' se perdió. Abortando escrituras.")]
    LockLost { lock_name: String },

    #[error("Error de base de datos operando sobre tabla de bloqueos: {0}")]
    DatabaseError(String),
}

pub type Result<T> = std::result::Result<T, SyncAppError>;
