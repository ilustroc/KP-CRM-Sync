use crate::domain::table::CrmTable;
use crate::error::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcAction {
    Insert,
    Update,
    Delete,
}

impl std::str::FromStr for CdcAction {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_uppercase().as_str() {
            "INSERT" => Ok(Self::Insert),
            "UPDATE" => Ok(Self::Update),
            "DELETE" => Ok(Self::Delete),
            _ => Err(()),
        }
    }
}

impl CdcAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CdcRecord {
    pub id: u64,
    pub table: String,
    pub row_id: String,
    pub action: CdcAction,
    pub revision_id: String,
    pub created_at_utc: DateTime<Utc>,
}

/// Interfaz desacoplada para la lectura y confirmación de eventos CDC.
/// Permite adaptar el contrato definitivo de Laravel sin modificar el motor de sincronización.
#[async_trait::async_trait]
pub trait CdcSourceReader: Send + Sync {
    /// Lee un lote acotado de registros pendientes
    async fn fetch_pending_batch(
        &self,
        tables: &[CrmTable],
        limit: usize,
    ) -> Result<Vec<CdcRecord>>;

    /// Confirma en origen exclusivamente las revisiones que fueron consolidadas (COMMIT) en destino.
    /// Valida que la revisión coincida para no eliminar cambios concurrentes.
    async fn acknowledge_revisions(&self, records: &[CdcRecord]) -> Result<usize>;
}
