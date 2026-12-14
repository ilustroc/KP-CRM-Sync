pub mod asignaciones_v2;
pub mod excel_exporter;
pub mod executor;
pub mod incremental;
pub mod period;
pub mod queue;

#[allow(unused_imports)]
pub use asignaciones_v2::{
    build_payment_columns_layout, classify_canal_and_t_canal, classify_effective_situacion,
    distribute_group_meta, excel_filename_for_period, format_estado_pago, format_month_abbr,
    is_excluded_operational_gestor, is_zero_meta_gestor, mejor_gestion_header, normalize_label,
    normalize_tipificacion, previous_n_periods, resolve_situacion_and_mc, validate_meta_rules,
    AlcanceMeta, AsignacionesV2Generator, AsignacionesV2Summary, CategoriaMc, IncrementalMetaGroup,
    MetaRuleSpec, MetaValidationDiagnostic, PaymentColumnKind, PaymentColumnSpec,
    PaymentLinkageStats, TCanal, ASIGNACIONES_COOPERATIVE_LOCK, PAYMENT_HISTORY_START_YEAR,
};
#[allow(unused_imports)]
pub use excel_exporter::{build_excel_headers, AsignacionesExcelExporter, ExcelExportSummary};
#[allow(unused_imports)]
pub use executor::ReportExecutor;
#[allow(unused_imports)]
pub use incremental::{
    AffectedClientGroup, CambioAuditRecord, IncrementalReportResolver, IncrementalReportSummary,
};
#[allow(unused_imports)]
pub use period::PeriodManager;
#[allow(unused_imports)]
pub use queue::{PendingReportItem, ReportQueue};
