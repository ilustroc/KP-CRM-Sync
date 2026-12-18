use crate::domain::key::CdcKeyKind;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CrmTable {
    Migrations,
    Users,
    ClientesCuentas,
    CcdArchivos,
    PagosLotes,
    CcdAssociationRuns,
    AsignarClientes,
    ClienteBloqueos,
    CnaSolicitudes,
    CcdClientes,
    Pagos,
    PromesasPago,
    Notifications,
    CcdClienteCuenta,
    PromesaCuotas,
    PromesaOperaciones,
    Fondos,
    CosechasFondos,
}

impl CrmTable {
    /// Mapea exclusivamente los 18 nombres de tabla exactos del contrato manifest-v3.json.
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim() {
            "migrations" => Some(Self::Migrations),
            "users" => Some(Self::Users),
            "clientes_cuentas" => Some(Self::ClientesCuentas),
            "ccd_archivos" => Some(Self::CcdArchivos),
            "pagos_lotes" => Some(Self::PagosLotes),
            "ccd_association_runs" => Some(Self::CcdAssociationRuns),
            "asignar_clientes" => Some(Self::AsignarClientes),
            "cliente_bloqueos" => Some(Self::ClienteBloqueos),
            "cna_solicitudes" => Some(Self::CnaSolicitudes),
            "ccd_clientes" => Some(Self::CcdClientes),
            "pagos" => Some(Self::Pagos),
            "promesas_pago" => Some(Self::PromesasPago),
            "notifications" => Some(Self::Notifications),
            "ccd_cliente_cuenta" => Some(Self::CcdClienteCuenta),
            "promesa_cuotas" => Some(Self::PromesaCuotas),
            "promesa_operaciones" => Some(Self::PromesaOperaciones),
            "fondos" => Some(Self::Fondos),
            "cosechas_fondos" => Some(Self::CosechasFondos),
            _ => None,
        }
    }

    pub fn table_name(&self) -> &'static str {
        match self {
            Self::Migrations => "migrations",
            Self::Users => "users",
            Self::ClientesCuentas => "clientes_cuentas",
            Self::CcdArchivos => "ccd_archivos",
            Self::PagosLotes => "pagos_lotes",
            Self::CcdAssociationRuns => "ccd_association_runs",
            Self::AsignarClientes => "asignar_clientes",
            Self::ClienteBloqueos => "cliente_bloqueos",
            Self::CnaSolicitudes => "cna_solicitudes",
            Self::CcdClientes => "ccd_clientes",
            Self::Pagos => "pagos",
            Self::PromesasPago => "promesas_pago",
            Self::Notifications => "notifications",
            Self::CcdClienteCuenta => "ccd_cliente_cuenta",
            Self::PromesaCuotas => "promesa_cuotas",
            Self::PromesaOperaciones => "promesa_operaciones",
            Self::Fondos => "fondos",
            Self::CosechasFondos => "cosechas_fondos",
        }
    }

    pub fn primary_key(&self) -> &'static str {
        "id"
    }

    pub fn key_kind(&self) -> CdcKeyKind {
        match self {
            Self::Notifications => CdcKeyKind::Text,
            _ => CdcKeyKind::Uint,
        }
    }

    pub fn key_bits(&self) -> Option<u8> {
        match self {
            Self::Notifications => None,
            Self::Migrations => Some(32),
            _ => Some(64),
        }
    }

    /// Indica si la tabla forma parte del piloto heredado de 3 tablas (CDC v1/v2).
    pub fn is_pilot(&self) -> bool {
        matches!(
            self,
            Self::AsignarClientes | Self::ClientesCuentas | Self::Users
        )
    }

    /// Proyección reducida heredada únicamente del piloto v1/v2 de 3 tablas.
    pub fn pilot_columns(&self) -> &'static [&'static str] {
        match self {
            Self::AsignarClientes => &[
                "id",
                "numdoc",
                "operacion",
                "cliente_cuenta_id",
                "name",
                "solicitante_user_id",
                "asesor_destino_user_id",
                "fecha_solicitud",
                "motivo",
                "estado",
                "aprobado_por_user_id",
                "fecha_aprobacion",
                "observacion_resolucion",
                "origen",
                "created_at",
                "updated_at",
            ],
            Self::ClientesCuentas => &[
                "id",
                "numdoc",
                "cuenta",
                "nombre",
                "operacion",
                "entidad",
                "producto",
                "cosecha",
            ],
            Self::Users => &["id", "name", "role", "active"],
            _ => &[],
        }
    }

    /// Orden topológico exacto de inserción acorde al manifiesto CDC-16 v3.
    pub fn dependency_order(&self) -> u32 {
        match self {
            Self::Migrations => 0,
            Self::Users => 1,
            Self::ClientesCuentas => 2,
            Self::CcdArchivos => 3,
            Self::PagosLotes => 4,
            Self::CcdAssociationRuns => 5,
            Self::AsignarClientes => 6,
            Self::ClienteBloqueos => 7,
            Self::CnaSolicitudes => 8,
            Self::CcdClientes => 9,
            Self::Pagos => 10,
            Self::PromesasPago => 11,
            Self::Notifications => 12,
            Self::CcdClienteCuenta => 13,
            Self::PromesaCuotas => 14,
            Self::PromesaOperaciones => 15,
            Self::Fondos => 16,
            Self::CosechasFondos => 17,
        }
    }

    /// Lista blanca exacta de las 211 columnas autorizadas por `manifest-v3.json`.
    /// Excluye estrictamente `users.{email_verified_at,password,remember_token}` y `notifications.data`.
    pub fn replicated_columns(&self) -> &'static [&'static str] {
        match self {
            Self::Migrations => &["id", "migration", "batch"],
            Self::Users => &[
                "id",
                "name",
                "email",
                "role",
                "supervisor_id",
                "active",
                "created_at",
                "updated_at",
            ],
            Self::ClientesCuentas => &[
                "id",
                "numdoc",
                "cuenta",
                "nombre",
                "dpto",
                "operacion",
                "entidad",
                "producto",
                "cosecha",
                "moneda",
                "fecha_compra",
                "fecha_castigo",
                "deuda_capital",
                "interes",
                "deuda_total",
                "direccion",
                "provincia",
                "distrito",
                "created_at",
                "updated_at",
            ],
            Self::CcdArchivos => &[
                "id",
                "disk",
                "path",
                "sha256",
                "size_bytes",
                "mime_type",
                "nombre_original",
                "verified_at",
                "created_at",
                "updated_at",
            ],
            Self::PagosLotes => &[
                "id",
                "archivo",
                "usuario_id",
                "total_registros",
                "created_at",
                "updated_at",
            ],
            Self::CcdAssociationRuns => &[
                "id",
                "execution_id",
                "mode",
                "status",
                "filters",
                "batch_size",
                "last_ccd_id",
                "processed",
                "eligible",
                "confirmed",
                "already_confirmed",
                "not_eligible",
                "reviews",
                "conflicts",
                "errors",
                "elapsed_seconds",
                "documents_per_second",
                "last_query_count",
                "peak_memory_bytes",
                "last_report_path",
                "stop_reason",
                "started_at",
                "last_heartbeat_at",
                "finished_at",
                "created_at",
                "updated_at",
            ],
            Self::AsignarClientes => &[
                "id",
                "numdoc",
                "operacion",
                "cliente_cuenta_id",
                "name",
                "solicitante_user_id",
                "asesor_destino_user_id",
                "fecha_solicitud",
                "motivo",
                "estado",
                "aprobado_por_user_id",
                "fecha_aprobacion",
                "observacion_resolucion",
                "origen",
                "created_at",
                "updated_at",
            ],
            Self::ClienteBloqueos => &[
                "id",
                "user_id",
                "numdoc",
                "motivo",
                "created_at",
                "updated_at",
            ],
            Self::CnaSolicitudes => &[
                "id",
                "correlativo",
                "nro_carta",
                "fecha_pago_realizado",
                "monto_pagado",
                "observacion",
                "numdoc",
                "titular",
                "producto",
                "operaciones",
                "nota",
                "workflow_estado",
                "user_id",
                "pre_aprobado_por",
                "pre_aprobado_at",
                "aprobado_por",
                "aprobado_at",
                "rechazado_por",
                "rechazado_at",
                "motivo_rechazo",
                "docx_path",
                "pdf_path",
                "created_at",
                "updated_at",
            ],
            Self::CcdClientes => &["id", "numdoc", "pdf", "cosecha", "link", "ccd_archivo_id"],
            Self::Pagos => &[
                "id",
                "lote_id",
                "numdoc",
                "operacion",
                "entidad",
                "nombre_cliente",
                "monto_pagado",
                "fecha",
                "gestor",
                "cosecha",
                "cuenta_recaudo",
                "created_at",
                "updated_at",
            ],
            Self::PromesasPago => &[
                "id",
                "numdoc",
                "telefono",
                "operacion",
                "fecha_promesa",
                "fecha_pago",
                "monto",
                "workflow_estado",
                "tipo",
                "nro_cuotas",
                "monto_convenio",
                "monto_cuota",
                "cuota_dia",
                "estado",
                "nota",
                "user_id",
                "created_at",
                "updated_at",
                "pre_aprobado_por",
                "pre_aprobado_at",
                "nota_preaprobacion",
                "aprobado_por",
                "aprobado_at",
                "nota_aprobacion",
                "rechazado_por",
                "rechazado_at",
                "nota_rechazo",
            ],
            Self::Notifications => &[
                "id",
                "type",
                "notifiable_type",
                "notifiable_id",
                "read_at",
                "created_at",
                "updated_at",
            ],
            Self::CcdClienteCuenta => &[
                "id",
                "ccd_cliente_id",
                "cliente_cuenta_id",
                "estado",
                "metodo_verificacion",
                "evidencia",
                "confirmado_por_user_id",
                "confirmado_at",
                "created_at",
                "updated_at",
            ],
            Self::PromesaCuotas => &[
                "id",
                "promesa_id",
                "nro",
                "fecha",
                "monto",
                "es_balon",
                "created_at",
                "updated_at",
            ],
            Self::PromesaOperaciones => {
                &["id", "promesa_id", "operacion", "created_at", "updated_at"]
            }
            Self::Fondos => &[
                "id",
                "codigo",
                "etiqueta",
                "nombre_legal",
                "cna_sufijo",
                "es_default",
                "activo",
                "created_at",
                "updated_at",
            ],
            Self::CosechasFondos => &[
                "id",
                "cosecha",
                "fondo_id",
                "activo",
                "observacion",
                "created_at",
                "updated_at",
            ],
        }
    }

    /// Todas las 18 tablas en orden topológico de inserción (padres antes que hijas).
    pub fn all_in_dependency_order() -> Vec<Self> {
        vec![
            Self::Migrations,
            Self::Users,
            Self::ClientesCuentas,
            Self::CcdArchivos,
            Self::PagosLotes,
            Self::CcdAssociationRuns,
            Self::AsignarClientes,
            Self::ClienteBloqueos,
            Self::CnaSolicitudes,
            Self::CcdClientes,
            Self::Pagos,
            Self::PromesasPago,
            Self::Notifications,
            Self::CcdClienteCuenta,
            Self::PromesaCuotas,
            Self::PromesaOperaciones,
            Self::Fondos,
            Self::CosechasFondos,
        ]
    }
}
