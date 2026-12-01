use chrono::{DateTime, Datelike, Duration, Utc};

pub struct PeriodManager;

impl PeriodManager {
    /// Calcula el periodo YYYYMM para un instante UTC dado en America/Lima (UTC-5 todo el año).
    pub fn period_lima_for_utc(utc_now: DateTime<Utc>) -> u32 {
        let lima_time = utc_now - Duration::hours(5);
        (lima_time.year() as u32) * 100 + lima_time.month()
    }

    /// Calcula el periodo actual en la zona horaria America/Lima (UTC-5 sin horario de verano).
    pub fn current_period_lima() -> u32 {
        Self::period_lima_for_utc(Utc::now())
    }

    /// Valida formato YYYYMM válido.
    pub fn is_valid_yyyymm(period: u32) -> bool {
        let year = period / 100;
        let month = period % 100;
        (2000..=2099).contains(&year) && (1..=12).contains(&month)
    }

    /// Indica si `period` corresponde a un periodo histórico anterior al periodo activo vigente.
    pub fn is_historical(period: u32, active_period: u32) -> bool {
        period < active_period
    }

    /// Resuelve dinámicamente el nombre de la tabla de exclusiones para el periodo dado.
    pub fn exclusions_table_name(period: u32) -> String {
        format!("asignaciones_excluidas_{}", period)
    }

    /// Valida si el periodo calculado se encuentra explícitamente habilitado para operaciones.
    pub fn is_period_enabled(period: u32, enabled_periods: &[u32]) -> bool {
        enabled_periods.contains(&period)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn test_period_calculation_lima() {
        let period = PeriodManager::current_period_lima();
        assert!(PeriodManager::is_valid_yyyymm(period));
    }

    #[test]
    fn test_period_lima_boundary_dec_2026_to_jan_2027() {
        // 2027-01-01 04:59:59 UTC == 2026-12-31 23:59:59 America/Lima -> 202612
        let before_midnight_lima = Utc.with_ymd_and_hms(2027, 1, 1, 4, 59, 59).unwrap();
        assert_eq!(
            PeriodManager::period_lima_for_utc(before_midnight_lima),
            202612
        );

        // 2027-01-01 05:00:00 UTC == 2027-01-01 00:00:00 America/Lima -> 202701
        let at_midnight_lima = Utc.with_ymd_and_hms(2027, 1, 1, 5, 0, 0).unwrap();
        assert_eq!(PeriodManager::period_lima_for_utc(at_midnight_lima), 202701);

        assert_eq!(
            PeriodManager::exclusions_table_name(202701),
            "asignaciones_excluidas_202701"
        );
        assert!(PeriodManager::is_historical(202612, 202701));
        assert!(!PeriodManager::is_historical(202701, 202701));
    }

    #[test]
    fn test_period_validation() {
        let active = 202701;
        let enabled = vec![active];
        assert!(PeriodManager::is_period_enabled(202701, &enabled));
        assert!(!PeriodManager::is_period_enabled(202612, &enabled));
    }
}
