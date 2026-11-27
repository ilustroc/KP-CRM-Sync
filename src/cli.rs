use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Parser, Debug)]
#[command(
    name = "kp-crm-sync",
    author = "KP INVEST Data Engineering Team",
    version = "3.0.0",
    about = "Motor de sincronización incremental y reconciliación de alto rendimiento MariaDB -> MySQL para KP INVEST"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,

    /// Nivel de logging (trace, debug, info, warn, error)
    #[arg(short, long, env = "RUST_LOG", default_value = "info", global = true)]
    pub log_level: String,

    /// Formato de log (text, json)
    #[arg(
        long,
        env = "KP_SYNC_LOG_FORMAT",
        default_value = "text",
        global = true
    )]
    pub log_format: LogFormat,

    /// Archivo de configuración opcional (.env)
    #[arg(short, long, global = true)]
    pub config: Option<String>,
}

#[derive(Subcommand, Debug, Clone)]
pub enum Commands {
    /// Verifica conectividad, permisos, versiones, CDC y estado de tablas (solo lectura)
    Doctor,

    /// Muestra el estado actual del CDC, réplica, última ejecución y reportes
    Status,

    /// Ejecuta la sincronización incremental basada en CDC
    Sync(SyncArgs),

    /// Ejecuta la reconciliación exhaustiva basada en streaming de claves y hashes
    Reconcile(ReconcileArgs),

    /// Inicializa una réplica desde cero o valida el snapshot consistente inicial
    Bootstrap(BootstrapArgs),
}

#[derive(Args, Debug, Clone)]
pub struct SyncArgs {
    /// Ejecuta en modo simulación sin modificar MySQL ni confirmar en Hostinger
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,

    /// Aplica los cambios en MySQL y confirma las revisiones procesadas en Hostinger
    #[arg(long, default_value_t = false)]
    pub apply: bool,

    /// Lista opcional de tablas a sincronizar (separadas por coma)
    #[arg(short, long)]
    pub tables: Option<String>,

    /// Tamaño de lote de registros por transacción
    #[arg(short, long)]
    pub batch_size: Option<usize>,

    /// Presupuesto máximo de ejecución en segundos antes de pausar
    #[arg(long)]
    pub max_budget_secs: Option<u64>,

    /// Ejecuta el refresco de reportes pendientes al terminar la sincronización
    #[arg(long, default_value_t = true)]
    pub run_reports: bool,
}

#[derive(Args, Debug, Clone)]
pub struct ReconcileArgs {
    /// Ejecuta en modo simulación sin aplicar correcciones
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,

    /// Aplica inserciones, modificaciones y eliminaciones detectadas en la réplica
    #[arg(long, default_value_t = false)]
    pub apply: bool,

    /// Tablas específicas a reconciliar (separadas por coma)
    #[arg(short, long)]
    pub tables: Option<String>,

    /// Tamaño de bloque de streaming (paginación por clave primaria)
    #[arg(short, long)]
    pub batch_size: Option<usize>,

    /// Permite eliminación de filas huérfanas en réplica (protección explícita)
    #[arg(long, default_value_t = false)]
    pub allow_deletes: bool,
}

#[derive(Args, Debug, Clone)]
pub struct BootstrapArgs {
    /// Ejecuta en modo simulación sin escribir en destino
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,

    /// Aplica la carga inicial
    #[arg(long, default_value_t = false)]
    pub apply: bool,

    /// Tablas a inicializar
    #[arg(short, long)]
    pub tables: Option<String>,

    /// Tamaño de bloque para inserciones masivas
    #[arg(short, long)]
    pub batch_size: Option<usize>,
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}
