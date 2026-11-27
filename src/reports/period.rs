use chrono::{Duration, Utc};

pub struct PeriodManager;

impl PeriodManager {
    /// Calcula el periodo actual en la zona horaria America/Lima (UTC-5 sin horario de verano)
    pub fn current_period_lima() -> u32 {
        let lima_time = Utc::now() - Duration::hours(5);
        let period_str = lima_time.format("%Y%m").to_string();
        period_str.parse::<u32>().unwrap_or(202611)
    }

    /// Valida si el periodo calculado se encuentra explícitamente habilitado para operaciones
    pub fn is_period_enabled(period: u32, enabled_periods: &[u32]) -> bool {
        enabled_periods.contains(&period)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_period_calculation_lima() {
        let period = PeriodManager::current_period_lima();
        assert!(
            period >= 202401,
            "Periodo debe ser un formato YYYYMM válido"
        );
        assert!(
            period <= 209912,
            "Periodo debe ser un formato YYYYMM válido"
        );
    }

    #[test]
    fn test_period_validation() {
        let enabled = vec![202611, 202612];
        assert!(PeriodManager::is_period_enabled(202611, &enabled));
        assert!(PeriodManager::is_period_enabled(202612, &enabled));
        assert!(!PeriodManager::is_period_enabled(202501, &enabled));
    }
}
