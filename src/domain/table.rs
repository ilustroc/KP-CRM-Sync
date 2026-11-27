use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CrmTable {
    Users,
    ClientesCuentas,
    AsignarClientes,
    ClienteBloqueos,
    CnaSolicitudes,
    CcdClientes,
    CcdArchivos,
    CcdClienteCuenta,
    CcdAssociationRuns,
    PagosLotes,
    Pagos,
    PromesasPago,
    PromesaCuotas,
    PromesaOperaciones,
    Notifications,
    Migrations,
}

impl CrmTable {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_lowercase().as_str() {
            "users" => Some(Self::Users),
            "clientes_cuentas" => Some(Self::ClientesCuentas),
            "asignar_clientes" => Some(Self::AsignarClientes),
            "cliente_bloqueos" => Some(Self::ClienteBloqueos),
            "cna_solicitudes" => Some(Self::CnaSolicitudes),
            "ccd_clientes" => Some(Self::CcdClientes),
            "ccd_archivos" => Some(Self::CcdArchivos),
            "ccd_cliente_cuenta" => Some(Self::CcdClienteCuenta),
            "ccd_association_runs" => Some(Self::CcdAssociationRuns),
            "pagos_lotes" => Some(Self::PagosLotes),
            "pagos" | "pagos_propia" => Some(Self::Pagos),
            "promesas_pago" => Some(Self::PromesasPago),
            "promesa_cuotas" => Some(Self::PromesaCuotas),
            "promesa_operaciones" => Some(Self::PromesaOperaciones),
            "notifications" => Some(Self::Notifications),
            "migrations" => Some(Self::Migrations),
            _ => None,
        }
    }

    pub fn table_name(&self) -> &'static str {
        match self {
            Self::Users => "users",
            Self::ClientesCuentas => "clientes_cuentas",
            Self::AsignarClientes => "asignar_clientes",
            Self::ClienteBloqueos => "cliente_bloqueos",
            Self::CnaSolicitudes => "cna_solicitudes",
            Self::CcdClientes => "ccd_clientes",
            Self::CcdArchivos => "ccd_archivos",
            Self::CcdClienteCuenta => "ccd_cliente_cuenta",
            Self::CcdAssociationRuns => "ccd_association_runs",
            Self::PagosLotes => "pagos_lotes",
            Self::Pagos => "pagos",
            Self::PromesasPago => "promesas_pago",
            Self::PromesaCuotas => "promesa_cuotas",
            Self::PromesaOperaciones => "promesa_operaciones",
            Self::Notifications => "notifications",
            Self::Migrations => "migrations",
        }
    }

    pub fn primary_key(&self) -> &'static str {
        "id"
    }

    /// Indica si la tabla forma parte del piloto CDC activo
    pub fn is_pilot(&self) -> bool {
        matches!(
            self,
            Self::AsignarClientes | Self::ClientesCuentas | Self::Users
        )
    }

    /// Columnas de la proyección reducida del piloto CDC según contrato Laravel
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

    pub fn dependency_order(&self) -> u32 {
        match self {
            Self::Migrations => 0,
            Self::Users => 1,
            Self::ClientesCuentas => 2,
            Self::AsignarClientes => 3,
            Self::ClienteBloqueos => 4,
            Self::CnaSolicitudes => 5,
            Self::CcdClientes => 6,
            Self::CcdArchivos => 7,
            Self::CcdClienteCuenta => 8,
            Self::CcdAssociationRuns => 9,
            Self::PagosLotes => 10,
            Self::Pagos => 11,
            Self::PromesasPago => 12,
            Self::PromesaCuotas => 13,
            Self::PromesaOperaciones => 14,
            Self::Notifications => 15,
        }
    }

    /// Columnas autorizadas para réplica.
    /// Para tablas piloto devuelve estrictamente la proyección del contrato Laravel.
    /// Excluye contraseñas, tokens y secretos de autenticación.
    pub fn replicated_columns(&self) -> &'static [&'static str] {
        if self.is_pilot() {
            return self.pilot_columns();
        }

        match self {
            Self::ClienteBloqueos => {
                &["id", "user_id", "dni", "motivo", "created_at", "updated_at"]
            }
            Self::CnaSolicitudes => &[
                "id",
                "correlativo",
                "nro_carta",
                "fecha_pago_realizado",
                "monto_pagado",
                "observacion",
                "dni",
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
            Self::CcdClientes => &["id", "numdoc", "pdf", "cosecha", "link"],
            Self::CcdArchivos => &[
                "id",
                "nombre_archivo",
                "ruta",
                "tamano",
                "created_at",
                "updated_at",
            ],
            Self::CcdClienteCuenta => &["id", "cliente_cuenta_id", "ccd_archivo_id", "created_at"],
            Self::CcdAssociationRuns => &["id", "run_date", "total_asociados", "created_at"],
            Self::PagosLotes => &[
                "id",
                "tipo",
                "archivo",
                "usuario_id",
                "total_registros",
                "created_at",
                "updated_at",
            ],
            Self::Pagos => &[
                "id",
                "lote_id",
                "dni",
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
                "dni",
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
            Self::PromesaOperaciones => &[
                "id",
                "promesa_id",
                "operacion",
                "cartera",
                "created_at",
                "updated_at",
            ],
            Self::Notifications => &[
                "id",
                "type",
                "notifiable_type",
                "notifiable_id",
                "data",
                "read_at",
                "created_at",
                "updated_at",
            ],
            Self::Migrations => &["id", "migration", "batch"],
            _ => &[],
        }
    }

    /// Retorna todas las tablas en orden de dependencia para inserción / reconciliación
    pub fn all_in_dependency_order() -> Vec<Self> {
        vec![
            Self::Migrations,
            Self::Users,
            Self::ClientesCuentas,
            Self::AsignarClientes,
            Self::ClienteBloqueos,
            Self::CnaSolicitudes,
            Self::CcdClientes,
            Self::CcdArchivos,
            Self::CcdClienteCuenta,
            Self::CcdAssociationRuns,
            Self::PagosLotes,
            Self::Pagos,
            Self::PromesasPago,
            Self::PromesaCuotas,
            Self::PromesaOperaciones,
            Self::Notifications,
        ]
    }
}
