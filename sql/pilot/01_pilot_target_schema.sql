-- ============================================================================
-- KP CRM Sync V3 - Piloto CDC Sombra
-- Base de datos: kp_crm_replica_v3_test
-- Aislamiento estricto: no crea ni modifica esquemas productivos
-- ============================================================================

CREATE DATABASE IF NOT EXISTS kp_crm_replica_v3_test
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE kp_crm_replica_v3_test;

-- 1. users (proyección del contrato CDC: id, name, role, active)
CREATE TABLE IF NOT EXISTS kp_crm_replica_v3_test.`users` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `name` varchar(255) NOT NULL,
  `role` varchar(50) NOT NULL DEFAULT 'usuario',
  `active` tinyint(1) NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. clientes_cuentas (proyección del contrato CDC: id, numdoc, cuenta, nombre, operacion, entidad, producto, cosecha)
CREATE TABLE IF NOT EXISTS kp_crm_replica_v3_test.`clientes_cuentas` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(30) DEFAULT NULL,
  `cuenta` varchar(50) DEFAULT NULL,
  `nombre` varchar(180) DEFAULT NULL,
  `operacion` varchar(50) DEFAULT NULL,
  `entidad` varchar(120) DEFAULT NULL,
  `producto` varchar(120) DEFAULT NULL,
  `cosecha` varchar(120) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_cc_numdoc` (`numdoc`),
  KEY `idx_cc_operacion` (`operacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. asignar_clientes (proyección del contrato CDC: id, numdoc, operacion, cliente_cuenta_id, name,
--    solicitante_user_id, asesor_destino_user_id, fecha_solicitud, motivo, estado, aprobado_por_user_id,
--    fecha_aprobacion, observacion_resolucion, origen, created_at, updated_at)
CREATE TABLE IF NOT EXISTS kp_crm_replica_v3_test.`asignar_clientes` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(30) NOT NULL,
  `operacion` varchar(50) NOT NULL,
  `cliente_cuenta_id` bigint(20) UNSIGNED DEFAULT NULL,
  -- Nullable in the source contract.  Do not turn a legitimate NULL into an
  -- empty string: that changes Laravel's observable state.
  `name` varchar(150) DEFAULT NULL,
  `solicitante_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `asesor_destino_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `fecha_solicitud` datetime DEFAULT NULL,
  `motivo` text DEFAULT NULL,
  `estado` enum('pendiente','aprobada','rechazada') NOT NULL DEFAULT 'aprobada',
  `aprobado_por_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `fecha_aprobacion` datetime DEFAULT NULL,
  `observacion_resolucion` text DEFAULT NULL,
  `origen` varchar(30) NOT NULL DEFAULT 'carga_masiva',
  `created_at` timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at` timestamp NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  KEY `idx_ac_numdoc` (`numdoc`),
  KEY `idx_ac_operacion` (`operacion`),
  KEY `idx_ac_cliente_cuenta_id` (`cliente_cuenta_id`),
  KEY `idx_ac_solicitante_user_id` (`solicitante_user_id`),
  KEY `idx_ac_asesor_destino_user_id` (`asesor_destino_user_id`),
  KEY `idx_ac_aprobado_por_user_id` (`aprobado_por_user_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
