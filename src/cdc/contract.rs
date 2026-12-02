use crate::domain::key::CdcKey;
use crate::domain::row::DatabaseRow;
use crate::domain::table::CrmTable;
use crate::error::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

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

/// Registro pendiente en la cola heredada crm_sync_dirty (piloto v1/v2 de 3 tablas)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcRecord {
    pub tabla: String,
    pub fila_id: u64,
    pub revision: String,
    pub fecha_utc: DateTime<Utc>,
}

/// Estado de la captura CDC heredada en MariaDB Hostinger (tabla crm_sync_state)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcState {
    pub epoch: String,
    pub capture_active: bool,
}

/// Registro pendiente en la cola CDC-16 `crm_sync_dirty_v3` (claves `uint` y `text`)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcV3Record {
    pub tabla: String,
    pub key: CdcKey,
    pub revision: String,
    pub fecha_utc: DateTime<Utc>,
}

/// Estado de captura CDC-16 v3 en MariaDB Hostinger (`crm_sync_state_v3`)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcV3State {
    pub epoch: String,
    pub capture_active: bool,
    pub manifest_sha256: String,
}

/// Métricas agregadas de expansión del grafo de dependencias en snapshot (sin PII/datos de clientes)
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotGraphMetrics {
    pub scheduled_keys: u64,
    pub queried_keys: u64,
    pub confirmed_absences: u64,
    pub expanded_dependencies: u64,
    pub queries: u64,
    pub retries: u64,
    pub hops: u64,
}

/// Lote consistente CDC-16 v3 bajo un único snapshot REPEATABLE READ en origen.
#[derive(Debug, Clone)]
pub struct CdcV3SnapshotBatch {
    pub state: CdcV3State,
    pub records: Vec<CdcV3Record>,
    pub source_rows: HashMap<(String, CdcKey), DatabaseRow>,
    /// Relaciones `(child_table, deleted_parent_key, fk_column)` confirmadas como vacías en el snapshot de origen.
    pub empty_fk_refs: HashSet<(String, CdcKey, String)>,
    /// Hijos `(child_table, child_key)` descubiertos en destino y verificados individualmente contra `snapshot_tx`.
    pub inspected_children: HashSet<(String, CdcKey)>,
    /// Filas dependientes `(table, key)` incluidas por cierre de grafo sin revisión propia en `records` (no se ACKean).
    pub dependent_child_keys: Vec<(CrmTable, CdcKey)>,
    /// Métricas agregadas de lectura y expansión de dependencias del snapshot.
    pub graph_metrics: SnapshotGraphMetrics,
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

/// Lote consistente de captura heredado (v1/v2)
#[derive(Debug, Clone)]
pub struct CdcSnapshotBatch {
    pub state: CdcState,
    pub records: Vec<CdcRecord>,
    pub source_rows: HashMap<(String, u64), DatabaseRow>,
}

/// Interfaz desacoplada para la lectura y confirmación de eventos CDC heredados (v1/v2)
#[async_trait::async_trait]
pub trait CdcSourceReader: Send + Sync {
    async fn fetch_snapshot_batch(&self, limit: usize) -> Result<CdcSnapshotBatch>;

    async fn acknowledge_revision(
        &self,
        epoch: &str,
        tabla: &str,
        fila_id: u64,
        revision: &str,
    ) -> Result<AckStatus>;

    async fn diagnose_rejected_ack(
        &self,
        expected_epoch: &str,
        tabla: &str,
        fila_id: u64,
        expected_revision: &str,
    ) -> Result<AckDiagnosis>;
}
