-- ============================================================================
-- Base de datos kp_crm_replica: Réplica transaccional del CRM en MySQL VPS
-- ============================================================================

CREATE DATABASE IF NOT EXISTS kp_crm_replica
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE kp_crm_replica;

-- 1. users
CREATE TABLE IF NOT EXISTS `users` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `name` varchar(255) NOT NULL,
  `email` varchar(255) NOT NULL,
  `role` enum('administrador','supervisor','asesor','sistemas','soporte','usuario') NOT NULL DEFAULT 'usuario',
  `supervisor_id` bigint(20) UNSIGNED DEFAULT NULL,
  `email_verified_at` timestamp NULL DEFAULT NULL,
  `password` varchar(255) NOT NULL DEFAULT '',
  `remember_token` varchar(100) DEFAULT NULL,
  `active` tinyint(1) NOT NULL DEFAULT 1,
  `is_active` tinyint(1) NOT NULL DEFAULT 1,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `users_email_unique` (`email`),
  KEY `users_supervisor_id_idx` (`supervisor_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. clientes_cuentas
CREATE TABLE IF NOT EXISTS `clientes_cuentas` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `numdoc` varchar(30) DEFAULT NULL,
  `cuenta` varchar(50) DEFAULT NULL,
  `nombre` varchar(180) DEFAULT NULL,
  `dpto` varchar(80) DEFAULT NULL,
  `operacion` varchar(50) DEFAULT NULL,
  `entidad` varchar(120) DEFAULT NULL,
  `producto` varchar(120) DEFAULT NULL,
  `cosecha` varchar(120) DEFAULT NULL,
  `moneda` varchar(10) DEFAULT NULL,
  `fecha_compra` date DEFAULT NULL,
  `fecha_castigo` date DEFAULT NULL,
  `deuda_capital` decimal(18,2) DEFAULT NULL,
  `interes` decimal(18,2) DEFAULT NULL,
  `deuda_total` decimal(18,2) DEFAULT NULL,
  `direccion` varchar(200) DEFAULT NULL,
  `provincia` varchar(80) DEFAULT NULL,
  `distrito` varchar(80) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `idx_cc_numdoc_search` (`numdoc`,`entidad`,`moneda`,`deuda_total`,`deuda_capital`),
  KEY `idx_cc_numdoc` (`numdoc`),
  KEY `idx_cc_operacion` (`operacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. asignar_clientes
CREATE TABLE IF NOT EXISTS `asignar_clientes` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `numdoc` varchar(20) NOT NULL,
  `operacion` varchar(50) NOT NULL,
  `name` varchar(150) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `unique_asignacion_cliente` (`numdoc`,`operacion`),
  KEY `asignar_clientes_numdoc_index` (`numdoc`),
  KEY `asignar_clientes_operacion_index` (`operacion`),
  KEY `asignar_clientes_name_index` (`name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. cliente_bloqueos
CREATE TABLE IF NOT EXISTS `cliente_bloqueos` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `user_id` bigint(20) UNSIGNED NOT NULL,
  `dni` varchar(20) NOT NULL,
  `motivo` varchar(255) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `cliente_bloqueos_user_id_dni_unique` (`user_id`,`dni`),
  KEY `cliente_bloqueos_dni_index` (`dni`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. cna_solicitudes
CREATE TABLE IF NOT EXISTS `cna_solicitudes` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `correlativo` bigint(20) UNSIGNED DEFAULT NULL,
  `nro_carta` varchar(255) NOT NULL,
  `fecha_pago_realizado` date DEFAULT NULL,
  `monto_pagado` decimal(12,2) DEFAULT NULL,
  `observacion` text DEFAULT NULL,
  `dni` varchar(30) NOT NULL,
  `titular` varchar(255) DEFAULT NULL,
  `producto` varchar(255) DEFAULT NULL,
  `operaciones` longtext NOT NULL,
  `nota` text DEFAULT NULL,
  `workflow_estado` varchar(255) NOT NULL DEFAULT 'pendiente',
  `user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `pre_aprobado_por` bigint(20) UNSIGNED DEFAULT NULL,
  `pre_aprobado_at` timestamp NULL DEFAULT NULL,
  `aprobado_por` bigint(20) UNSIGNED DEFAULT NULL,
  `aprobado_at` timestamp NULL DEFAULT NULL,
  `rechazado_por` bigint(20) UNSIGNED DEFAULT NULL,
  `rechazado_at` timestamp NULL DEFAULT NULL,
  `motivo_rechazo` text DEFAULT NULL,
  `docx_path` varchar(255) DEFAULT NULL,
  `pdf_path` varchar(255) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `cna_solicitudes_nro_carta_unique` (`nro_carta`),
  KEY `cna_solicitudes_dni_index` (`dni`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 6. ccd_clientes
CREATE TABLE IF NOT EXISTS `ccd_clientes` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `numdoc` varchar(12) NOT NULL,
  `pdf` varchar(500) DEFAULT NULL,
  `cosecha` varchar(100) DEFAULT NULL,
  `link` varchar(500) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_ccd_clientes_numdoc` (`numdoc`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 7. ccd_archivos
CREATE TABLE IF NOT EXISTS `ccd_archivos` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `nombre_archivo` varchar(255) NOT NULL,
  `ruta` varchar(500) NOT NULL,
  `tamano` bigint(20) UNSIGNED DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 8. ccd_cliente_cuenta
CREATE TABLE IF NOT EXISTS `ccd_cliente_cuenta` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `cliente_cuenta_id` bigint(20) UNSIGNED NOT NULL,
  `ccd_archivo_id` bigint(20) UNSIGNED NOT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `idx_ccd_cc_ccid` (`cliente_cuenta_id`),
  KEY `idx_ccd_cc_archid` (`ccd_archivo_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 9. ccd_association_runs
CREATE TABLE IF NOT EXISTS `ccd_association_runs` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `run_date` datetime NOT NULL,
  `total_asociados` int(10) UNSIGNED NOT NULL DEFAULT 0,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 10. pagos_lotes
CREATE TABLE IF NOT EXISTS `pagos_lotes` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `tipo` varchar(50) NOT NULL,
  `archivo` varchar(255) DEFAULT NULL,
  `usuario_id` bigint(20) UNSIGNED DEFAULT NULL,
  `total_registros` int(10) UNSIGNED NOT NULL DEFAULT 0,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 11. pagos (pagos_propia)
CREATE TABLE IF NOT EXISTS `pagos` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `lote_id` bigint(20) UNSIGNED DEFAULT NULL,
  `dni` varchar(32) DEFAULT NULL,
  `operacion` varchar(64) DEFAULT NULL,
  `entidad` varchar(150) DEFAULT NULL,
  `nombre_cliente` varchar(255) DEFAULT NULL,
  `monto_pagado` decimal(15,2) DEFAULT NULL,
  `fecha` date DEFAULT NULL,
  `gestor` varchar(120) DEFAULT NULL,
  `cosecha` varchar(100) DEFAULT NULL,
  `cuenta_recaudo` varchar(100) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `fk_pagos_lote` (`lote_id`),
  KEY `idx_pagos_dni` (`dni`),
  KEY `idx_pagos_operacion` (`operacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 12. promesas_pago
CREATE TABLE IF NOT EXISTS `promesas_pago` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `dni` varchar(30) NOT NULL,
  `telefono` varchar(30) DEFAULT NULL,
  `operacion` varchar(50) DEFAULT NULL,
  `fecha_promesa` date NOT NULL,
  `fecha_pago` date DEFAULT NULL,
  `monto` decimal(18,2) NOT NULL DEFAULT 0.00,
  `workflow_estado` varchar(20) NOT NULL DEFAULT 'pendiente',
  `tipo` varchar(20) NOT NULL DEFAULT 'parcial',
  `nro_cuotas` int(10) UNSIGNED DEFAULT NULL,
  `monto_convenio` decimal(18,2) DEFAULT NULL,
  `monto_cuota` decimal(18,2) DEFAULT NULL,
  `cuota_dia` tinyint(3) UNSIGNED DEFAULT NULL,
  `estado` varchar(20) NOT NULL DEFAULT 'pendiente',
  `nota` varchar(500) DEFAULT NULL,
  `user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  `pre_aprobado_por` bigint(20) UNSIGNED DEFAULT NULL,
  `pre_aprobado_at` timestamp NULL DEFAULT NULL,
  `nota_preaprobacion` text DEFAULT NULL,
  `aprobado_por` bigint(20) UNSIGNED DEFAULT NULL,
  `aprobado_at` timestamp NULL DEFAULT NULL,
  `nota_aprobacion` text DEFAULT NULL,
  `rechazado_por` bigint(20) UNSIGNED DEFAULT NULL,
  `rechazado_at` timestamp NULL DEFAULT NULL,
  `nota_rechazo` varchar(500) DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `promesas_pago_user_id_foreign` (`user_id`),
  KEY `promesas_pago_dni_index` (`dni`),
  KEY `promesas_pago_operacion_index` (`operacion`),
  KEY `promesas_pago_workflow_estado_index` (`workflow_estado`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 13. promesa_cuotas
CREATE TABLE IF NOT EXISTS `promesa_cuotas` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `promesa_id` bigint(20) UNSIGNED NOT NULL,
  `nro` int(10) UNSIGNED NOT NULL,
  `fecha` date NOT NULL,
  `monto` decimal(12,2) NOT NULL,
  `es_balon` tinyint(1) NOT NULL DEFAULT 0,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  KEY `promesa_cuotas_promesa_id_nro_index` (`promesa_id`,`nro`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 14. promesa_operaciones
CREATE TABLE IF NOT EXISTS `promesa_operaciones` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `promesa_id` bigint(20) UNSIGNED NOT NULL,
  `operacion` varchar(50) NOT NULL,
  `cartera` varchar(50) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`),
  UNIQUE KEY `promesa_operaciones_promesa_id_operacion_unique` (`promesa_id`,`operacion`),
  KEY `promesa_operaciones_operacion_index` (`operacion`),
  KEY `promesa_operaciones_cartera_index` (`cartera`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 15. notifications
CREATE TABLE IF NOT EXISTS `notifications` (
  `id` char(36) NOT NULL,
  `type` varchar(255) NOT NULL,
  `notifiable_type` varchar(255) NOT NULL,
  `notifiable_id` bigint(20) UNSIGNED NOT NULL,
  `data` text NOT NULL,
  `read_at` timestamp NULL DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `notifications_notifiable_type_notifiable_id_index` (`notifiable_type`,`notifiable_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 16. migrations
CREATE TABLE IF NOT EXISTS `migrations` (
  `id` int(10) UNSIGNED NOT NULL AUTO_INCREMENT,
  `migration` varchar(255) NOT NULL,
  `batch` int(11) NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================================
-- Base de datos kp_crm_replica_v3_test: Réplica sombra para pruebas de integración aisladas
-- Sin claves foráneas físicas, siguiendo el contrato Laravel
-- ============================================================================
CREATE DATABASE IF NOT EXISTS kp_crm_replica_v3_test
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE kp_crm_replica_v3_test;

CREATE TABLE IF NOT EXISTS `users` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `name` varchar(255) NOT NULL,
  `role` enum('administrador','supervisor','asesor','sistemas','soporte','usuario') NOT NULL DEFAULT 'usuario',
  `active` tinyint(1) NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `clientes_cuentas` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(30) DEFAULT NULL,
  `cuenta` varchar(50) DEFAULT NULL,
  `nombre` varchar(180) DEFAULT NULL,
  `operacion` varchar(50) DEFAULT NULL,
  `entidad` varchar(120) DEFAULT NULL,
  `producto` varchar(120) DEFAULT NULL,
  `cosecha` varchar(120) DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `asignar_clientes` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(20) NOT NULL,
  `operacion` varchar(50) NOT NULL,
  `cliente_cuenta_id` bigint(20) UNSIGNED DEFAULT NULL,
  `name` varchar(150) NOT NULL,
  `solicitante_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `asesor_destino_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `fecha_solicitud` datetime DEFAULT NULL,
  `motivo` varchar(255) DEFAULT NULL,
  `estado` enum('pendiente','aprobada','rechazada') NOT NULL DEFAULT 'pendiente',
  `aprobado_por_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `fecha_aprobacion` datetime DEFAULT NULL,
  `observacion_resolucion` text DEFAULT NULL,
  `origen` enum('manual','automatica','carga_masiva') NOT NULL DEFAULT 'manual',
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
