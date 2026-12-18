pub mod asignaciones_v2;
pub mod executor;
pub mod incremental;
pub mod period;
pub mod queue;

#[allow(unused_imports)]
pub use asignaciones_v2::{
    build_payment_columns_layout, build_powerquery_commercial_headers,
    canonical_peru_departamento_and_zona, classify_canal_and_t_canal, classify_effective_situacion,
    distribute_group_meta, format_estado_pago, format_month_abbr, is_excluded_operational_gestor,
    is_zero_meta_gestor, load_canal_catalog, mejor_gestion_header, normalize_label,
    normalize_tipificacion, parse_physical_payment_column, previous_n_periods,
    resolve_canal_and_t_canal, resolve_departamento_and_zona_with_priority,
    resolve_situacion_and_mc, tipificacion_priority_rank, validate_meta_rules, AlcanceMeta,
    AsignacionesV2Generator, AsignacionesV2Summary, CategoriaMc, HistoricalPqBackfillSummary,
    IncrementalMetaGroup, MetaRuleSpec, MetaValidationDiagnostic, PaymentColumnKind,
    PaymentColumnSpec, PaymentLinkageStats, TCanal, ASIGNACIONES_COOPERATIVE_LOCK,
    PAYMENT_HISTORY_START_YEAR,
};
#[allow(unused_imports)]
pub use executor::ReportExecutor;
#[allow(unused_imports)]
pub use incremental::{
    AffectedClientGroup, CambioAuditRecord, IncrementalReportResolver, IncrementalReportSummary,
};
#[allow(unused_imports)]
pub use period::PeriodManager;
#[allow(unused_imports)]
pub use queue::{
    deferred_backoff_secs, deferred_retry_budget, PendingReportItem, ReportQueue,
    DEFERRED_BACKOFF_SECS_ATTEMPT_1, DEFERRED_BACKOFF_SECS_ATTEMPT_2,
    DEFERRED_BACKOFF_SECS_ATTEMPT_3, DEFERRED_BACKOFF_SECS_ATTEMPT_4, DEFERRED_BACKOFF_SECS_MAX,
    DEFERRED_RETRY_MAX_BATCH,
};
