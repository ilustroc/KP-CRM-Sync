-- ============================================================================
-- KP CRM Sync V3 - RUST-16 / RUST-PROD-02 Entorno Piloto Candidato (16 tablas / 195 cols)
-- Base de datos: kp_crm_replica_v16_test
-- Aislamiento estricto: independiente de kp_crm_replica (Python) y kp_crm_replica_v3_test (piloto v1/v2)
-- ============================================================================

CREATE DATABASE IF NOT EXISTS `kp_crm_replica_v16_test`
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE `kp_crm_replica_v16_test`;

CREATE TABLE IF NOT EXISTS `migrations` (
  `id` int unsigned NOT NULL,
  `migration` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `batch` int NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `users` (
  `id` bigint unsigned NOT NULL,
  `name` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `email` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `role` enum('administrador','supervisor','asesor','soporte') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `supervisor_id` bigint unsigned DEFAULT NULL,
  `active` tinyint(1) NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `users_email_idx` (`email`),
  KEY `users_supervisor_id_idx` (`supervisor_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `clientes_cuentas` (
  `id` bigint unsigned NOT NULL,
  `numdoc` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `cuenta` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `nombre` varchar(180) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `dpto` varchar(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `operacion` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `entidad` varchar(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `producto` varchar(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `cosecha` varchar(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `moneda` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `fecha_compra` date DEFAULT NULL,
  `fecha_castigo` date DEFAULT NULL,
  `deuda_capital` decimal(18,2) DEFAULT NULL,
  `interes` decimal(18,2) DEFAULT NULL,
  `deuda_total` decimal(18,2) DEFAULT NULL,
  `direccion` varchar(200) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `provincia` varchar(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `distrito` varchar(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_cc_numdoc_search` (`numdoc`,`entidad`,`moneda`,`deuda_total`,`deuda_capital`),
  KEY `wdbi_operacion_e79562a6c235` (`operacion`),
  KEY `wdbi_operacion_numdoc_updated_at_091ddf0ba4ea` (`operacion`,`numdoc`,`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `ccd_archivos` (
  `id` bigint unsigned NOT NULL,
  `disk` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `path` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `sha256` char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `size_bytes` bigint unsigned NOT NULL,
  `mime_type` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `nombre_original` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `verified_at` timestamp NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `ccd_archivos_path_unique` (`path`),
  KEY `ccd_archivos_sha256_unique` (`sha256`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `pagos_lotes` (
  `id` bigint unsigned NOT NULL,
  `archivo` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `usuario_id` bigint unsigned DEFAULT NULL,
  `total_registros` int unsigned NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `ccd_association_runs` (
  `id` bigint unsigned NOT NULL,
  `execution_id` char(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `mode` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `status` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `filters` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
  `batch_size` int unsigned NOT NULL,
  `last_ccd_id` int unsigned NOT NULL,
  `processed` bigint unsigned NOT NULL,
  `eligible` bigint unsigned NOT NULL,
  `confirmed` bigint unsigned NOT NULL,
  `already_confirmed` bigint unsigned NOT NULL,
  `not_eligible` bigint unsigned NOT NULL,
  `reviews` bigint unsigned NOT NULL,
  `conflicts` bigint unsigned NOT NULL,
  `errors` bigint unsigned NOT NULL,
  `elapsed_seconds` decimal(14,3) NOT NULL,
  `documents_per_second` decimal(12,4) NOT NULL,
  `last_query_count` bigint unsigned NOT NULL,
  `peak_memory_bytes` bigint unsigned NOT NULL,
  `last_report_path` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `stop_reason` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `started_at` timestamp NOT NULL,
  `last_heartbeat_at` timestamp NULL DEFAULT NULL,
  `finished_at` timestamp NULL DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `ccd_association_runs_execution_unique` (`execution_id`),
  KEY `ccd_association_runs_status_heartbeat_index` (`status`,`last_heartbeat_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `asignar_clientes` (
  `id` bigint unsigned NOT NULL,
  `numdoc` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `operacion` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `cliente_cuenta_id` bigint unsigned DEFAULT NULL,
  `name` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `solicitante_user_id` bigint unsigned DEFAULT NULL,
  `asesor_destino_user_id` bigint unsigned DEFAULT NULL,
  `fecha_solicitud` datetime DEFAULT NULL,
  `motivo` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `estado` enum('pendiente','aprobada','rechazada') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `aprobado_por_user_id` bigint unsigned DEFAULT NULL,
  `fecha_aprobacion` datetime DEFAULT NULL,
  `observacion_resolucion` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `origen` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `asignar_clientes_aprobado_por_user_id_idx` (`aprobado_por_user_id`),
  KEY `asignar_clientes_asesor_destino_user_id_idx` (`asesor_destino_user_id`),
  KEY `asignar_clientes_cuenta_vigente_idx` (`cliente_cuenta_id`,`estado`,`fecha_solicitud`,`id`),
  KEY `asignar_clientes_estado_fecha_idx` (`estado`,`fecha_solicitud`,`id`),
  KEY `asignar_clientes_numdoc_index` (`numdoc`),
  KEY `asignar_clientes_numdoc_operacion_vigente_idx` (`numdoc`,`operacion`,`estado`,`fecha_solicitud`,`id`),
  KEY `asignar_clientes_operacion_index` (`operacion`),
  KEY `asignar_clientes_solicitante_user_id_idx` (`solicitante_user_id`),
  KEY `wdbi_operacion_numdoc_fab5ca8d21ed` (`operacion`,`numdoc`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `cliente_bloqueos` (
  `id` bigint unsigned NOT NULL,
  `user_id` bigint unsigned NOT NULL,
  `numdoc` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `motivo` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `cliente_bloqueos_numdoc_index` (`numdoc`),
  KEY `cliente_bloqueos_user_id_numdoc_unique` (`user_id`,`numdoc`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `cna_solicitudes` (
  `id` bigint unsigned NOT NULL,
  `correlativo` bigint unsigned DEFAULT NULL,
  `nro_carta` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `fecha_pago_realizado` date DEFAULT NULL,
  `monto_pagado` decimal(12,2) DEFAULT NULL,
  `observacion` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `numdoc` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `titular` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `producto` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `operaciones` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `nota` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `workflow_estado` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `user_id` bigint unsigned DEFAULT NULL,
  `pre_aprobado_por` bigint unsigned DEFAULT NULL,
  `pre_aprobado_at` timestamp NULL DEFAULT NULL,
  `aprobado_por` bigint unsigned DEFAULT NULL,
  `aprobado_at` timestamp NULL DEFAULT NULL,
  `rechazado_por` bigint unsigned DEFAULT NULL,
  `rechazado_at` timestamp NULL DEFAULT NULL,
  `motivo_rechazo` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `docx_path` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `pdf_path` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `cna_solicitudes_nro_carta_unique` (`nro_carta`),
  KEY `cna_solicitudes_numdoc_index` (`numdoc`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `ccd_clientes` (
  `id` bigint unsigned NOT NULL,
  `numdoc` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `pdf` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `cosecha` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `link` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `ccd_archivo_id` bigint unsigned DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `ccd_clientes_ccd_archivo_id_foreign` (`ccd_archivo_id`),
  KEY `ccd_clientes_cosecha_id_index` (`cosecha`,`id`),
  KEY `ccd_clientes_cosecha_pdf_index` (`cosecha`,`pdf`),
  KEY `ccd_clientes_numdoc_cosecha_index` (`numdoc`,`cosecha`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `pagos` (
  `id` bigint unsigned NOT NULL,
  `lote_id` bigint unsigned DEFAULT NULL,
  `numdoc` varchar(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `operacion` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `entidad` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `nombre_cliente` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `monto_pagado` decimal(15,2) DEFAULT NULL,
  `fecha` date DEFAULT NULL,
  `gestor` varchar(120) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `cosecha` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `cuenta_recaudo` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `fk_pagos_lote` (`lote_id`),
  KEY `wdbi_fecha_operacion_numdoc_monto_pagado_15dd9eed9eb1` (`fecha`,`operacion`,`numdoc`,`monto_pagado`),
  KEY `wdbi_numdoc_fecha_monto_pagado_efe9b6b35f35` (`numdoc`,`fecha`,`monto_pagado`),
  KEY `wdbi_operacion_fecha_81b66bcb9339` (`operacion`,`fecha`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `promesas_pago` (
  `id` bigint unsigned NOT NULL,
  `numdoc` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `telefono` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `operacion` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `fecha_promesa` date NOT NULL,
  `fecha_pago` date DEFAULT NULL,
  `monto` decimal(18,2) NOT NULL,
  `workflow_estado` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `tipo` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `nro_cuotas` int unsigned DEFAULT NULL,
  `monto_convenio` decimal(18,2) DEFAULT NULL,
  `monto_cuota` decimal(18,2) DEFAULT NULL,
  `cuota_dia` tinyint unsigned DEFAULT NULL,
  `estado` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `nota` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `user_id` bigint unsigned DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  `pre_aprobado_por` bigint unsigned DEFAULT NULL,
  `pre_aprobado_at` timestamp NULL DEFAULT NULL,
  `nota_preaprobacion` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `aprobado_por` bigint unsigned DEFAULT NULL,
  `aprobado_at` timestamp NULL DEFAULT NULL,
  `nota_aprobacion` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `rechazado_por` bigint unsigned DEFAULT NULL,
  `rechazado_at` timestamp NULL DEFAULT NULL,
  `nota_rechazo` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `promesas_pago_aprobado_por_foreign` (`aprobado_por`),
  KEY `promesas_pago_numdoc_index` (`numdoc`),
  KEY `promesas_pago_operacion_index` (`operacion`),
  KEY `promesas_pago_pre_aprobado_por_foreign` (`pre_aprobado_por`),
  KEY `promesas_pago_rechazado_por_foreign` (`rechazado_por`),
  KEY `promesas_pago_user_id_foreign` (`user_id`),
  KEY `promesas_pago_workflow_estado_index` (`workflow_estado`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `notifications` (
  `id` char(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `type` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `notifiable_type` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `notifiable_id` bigint unsigned NOT NULL,
  `read_at` timestamp NULL DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `notifications_notifiable_type_notifiable_id_index` (`notifiable_type`,`notifiable_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `ccd_cliente_cuenta` (
  `id` bigint unsigned NOT NULL,
  `ccd_cliente_id` bigint unsigned NOT NULL,
  `cliente_cuenta_id` bigint unsigned NOT NULL,
  `estado` enum('candidata','confirmada','en_revision') CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `metodo_verificacion` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `evidencia` text CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
  `confirmado_por_user_id` bigint unsigned DEFAULT NULL,
  `confirmado_at` timestamp NULL DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `ccd_cliente_cuenta_ccd_estado_index` (`ccd_cliente_id`,`estado`),
  KEY `ccd_cliente_cuenta_confirmado_por_user_id_foreign` (`confirmado_por_user_id`),
  KEY `ccd_cliente_cuenta_cuenta_estado_index` (`cliente_cuenta_id`,`estado`),
  KEY `ccd_cliente_cuenta_unique` (`ccd_cliente_id`,`cliente_cuenta_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `promesa_cuotas` (
  `id` bigint unsigned NOT NULL,
  `promesa_id` bigint unsigned NOT NULL,
  `nro` int unsigned NOT NULL,
  `fecha` date NOT NULL,
  `monto` decimal(12,2) NOT NULL,
  `es_balon` tinyint(1) NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `promesa_cuotas_promesa_id_nro_index` (`promesa_id`,`nro`),
  KEY `wdbi_promesa_id_fecha_nro_monto_ad26f8d07875` (`promesa_id`,`fecha`,`nro`,`monto`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `promesa_operaciones` (
  `id` bigint unsigned NOT NULL,
  `promesa_id` bigint unsigned NOT NULL,
  `operacion` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `promesa_operaciones_operacion_index` (`operacion`),
  KEY `promesa_operaciones_promesa_id_operacion_unique` (`promesa_id`,`operacion`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `fondos` (
  `id` bigint unsigned NOT NULL,
  `codigo` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `etiqueta` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `nombre_legal` varchar(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `cna_sufijo` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `es_default` tinyint(1) NOT NULL,
  `activo` tinyint(1) NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `fondos_codigo_idx` (`codigo`),
  KEY `fondos_cna_sufijo_idx` (`cna_sufijo`),
  KEY `fondos_activo_idx` (`activo`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS `cosechas_fondos` (
  `id` bigint unsigned NOT NULL,
  `cosecha` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `fondo_id` bigint unsigned NOT NULL,
  `activo` tinyint(1) NOT NULL,
  `observacion` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  KEY `cosechas_fondos_cosecha_idx` (`cosecha`),
  KEY `cosechas_fondos_fondo_activo_index` (`fondo_id`,`activo`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci ROW_FORMAT=DYNAMIC;
