use crate::domain::row::DatabaseRow;
use crate::error::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcAction {
    Insert,
    Update,
    Delete,
    NoOp,
}

impl std::str::FromStr for CdcAction {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_uppercase().as_str() {
            "INSERT" => Ok(Self::Insert),
            "UPDATE" => Ok(Self::Update),
            "DELETE" => Ok(Self::Delete),
            "NOOP" | "NO_OP" => Ok(Self::NoOp),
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
            Self::NoOp => "NO_OP",
        }
    }
}

/// Registro pendiente en la cola crm_sync_dirty de MariaDB Hostinger
/// Contrato definitivo Laravel: PRIMARY KEY (tabla, fila_id), revision CHAR(36), fecha_utc DATETIME(6)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcRecord {
    pub tabla: String,
    pub fila_id: u64,
    pub revision: String,
    pub fecha_utc: DateTime<Utc>,
}

/// Estado de la captura CDC en MariaDB Hostinger (tabla crm_sync_state)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcState {
    pub epoch: String,
    pub capture_active: bool,
}

/// Resultado de confirmación mediante stored procedure crm_sync_ack_v1
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckStatus {
    Confirmed, // confirmed = 1
    Rejected,  // confirmed = 0 (revisión cambiada, época distinta o inactiva)
}

/// Diagnóstico detallado para confirmaciones devueltas con confirmed = 0
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AckDiagnosis {
    EpochMismatchOrInactive,
    Superseded { current_revision: String },
    AlreadyAbsent,
    SameRevisionStillPending { current_revision: String },
}

/// Lote consistente de captura: estado, claves pendientes y proyecciones leídas en la misma transacción
#[derive(Debug, Clone)]
pub struct CdcSnapshotBatch {
    pub state: CdcState,
    pub records: Vec<CdcRecord>,
    pub source_rows: HashMap<(String, u64), DatabaseRow>,
}

/// Interfaz desacoplada para la lectura y confirmación de eventos CDC
#[async_trait::async_trait]
pub trait CdcSourceReader: Send + Sync {
    /// Lee un snapshot consistente: época, capture_active, claves pendientes y filas de negocio
    async fn fetch_snapshot_batch(&self, limit: usize) -> Result<CdcSnapshotBatch>;

    /// Confirma en origen mediante CALL crm_sync_ack_v1(epoch, tabla, fila_id, revision)
    async fn acknowledge_revision(
        &self,
        epoch: &str,
        tabla: &str,
        fila_id: u64,
        revision: &str,
    ) -> Result<AckStatus>;

    /// Diagnostica la causa exacta cuando acknowledge_revision devuelve Rejected
    async fn diagnose_rejected_ack(
        &self,
        expected_epoch: &str,
        tabla: &str,
        fila_id: u64,
        expected_revision: &str,
    ) -> Result<AckDiagnosis>;
}
