-- Fixture without business rows. Derived from the supplied structural dump; run only in a disposable schema.
CREATE TABLE `migrations` (
  `id` int(10) UNSIGNED NOT NULL,
  `migration` varchar(255) NOT NULL,
  `batch` int(11) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `users` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `name` varchar(255) NOT NULL,
  `email` varchar(255) NOT NULL,
  `role` enum('administrador','supervisor','asesor','soporte') NOT NULL,
  `supervisor_id` bigint(20) UNSIGNED DEFAULT NULL,
  `email_verified_at` timestamp NULL DEFAULT NULL,
  `password` varchar(255) NOT NULL,
  `remember_token` varchar(100) DEFAULT NULL,
  `active` tinyint(1) NOT NULL DEFAULT 1,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `clientes_cuentas` (
  `id` bigint(20) UNSIGNED NOT NULL,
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
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp()
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `ccd_archivos` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `disk` varchar(64) NOT NULL,
  `path` varchar(500) NOT NULL,
  `sha256` char(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `size_bytes` bigint(20) UNSIGNED NOT NULL,
  `mime_type` varchar(100) NOT NULL,
  `nombre_original` varchar(500) NOT NULL,
  `verified_at` timestamp NOT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `pagos_lotes` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `archivo` varchar(255) DEFAULT NULL,
  `usuario_id` bigint(20) UNSIGNED DEFAULT NULL,
  `total_registros` int(10) UNSIGNED NOT NULL DEFAULT 0,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp()
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `ccd_association_runs` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `execution_id` char(36) NOT NULL,
  `mode` varchar(20) NOT NULL,
  `status` varchar(30) NOT NULL DEFAULT 'running',
  `filters` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL CHECK (json_valid(`filters`)),
  `batch_size` int(10) UNSIGNED NOT NULL,
  `last_ccd_id` int(10) UNSIGNED NOT NULL DEFAULT 0,
  `processed` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `eligible` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `confirmed` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `already_confirmed` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `not_eligible` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `reviews` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `conflicts` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `errors` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `elapsed_seconds` decimal(14,3) NOT NULL DEFAULT 0.000,
  `documents_per_second` decimal(12,4) NOT NULL DEFAULT 0.0000,
  `last_query_count` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `peak_memory_bytes` bigint(20) UNSIGNED NOT NULL DEFAULT 0,
  `last_report_path` varchar(500) DEFAULT NULL,
  `stop_reason` varchar(150) DEFAULT NULL,
  `started_at` timestamp NOT NULL,
  `last_heartbeat_at` timestamp NULL DEFAULT NULL,
  `finished_at` timestamp NULL DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `asignar_clientes` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(30) NOT NULL,
  `operacion` varchar(50) NOT NULL,
  `cliente_cuenta_id` bigint(20) UNSIGNED DEFAULT NULL,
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
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp()
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `cliente_bloqueos` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `user_id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(30) NOT NULL,
  `motivo` varchar(255) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `cna_solicitudes` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `correlativo` bigint(20) UNSIGNED DEFAULT NULL,
  `nro_carta` varchar(255) NOT NULL,
  `fecha_pago_realizado` date DEFAULT NULL,
  `monto_pagado` decimal(12,2) DEFAULT NULL,
  `observacion` text DEFAULT NULL,
  `numdoc` varchar(30) NOT NULL,
  `titular` varchar(255) DEFAULT NULL,
  `producto` varchar(255) DEFAULT NULL,
  `operaciones` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (json_valid(`operaciones`)),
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
  `updated_at` timestamp NULL DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `ccd_clientes` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(30) NOT NULL,
  `pdf` varchar(500) DEFAULT NULL,
  `cosecha` varchar(100) DEFAULT NULL,
  `link` varchar(500) DEFAULT NULL,
  `ccd_archivo_id` bigint(20) UNSIGNED DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `pagos` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `lote_id` bigint(20) UNSIGNED DEFAULT NULL,
  `numdoc` varchar(32) DEFAULT NULL,
  `operacion` varchar(64) DEFAULT NULL,
  `entidad` varchar(150) DEFAULT NULL,
  `nombre_cliente` varchar(255) DEFAULT NULL,
  `monto_pagado` decimal(15,2) DEFAULT NULL,
  `fecha` date DEFAULT NULL,
  `gestor` varchar(120) DEFAULT NULL,
  `cosecha` varchar(100) DEFAULT NULL,
  `cuenta_recaudo` varchar(100) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp()
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `promesas_pago` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `numdoc` varchar(30) NOT NULL,
  `telefono` varchar(30) DEFAULT NULL,
  `operacion` varchar(255) DEFAULT NULL,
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
  `nota_rechazo` varchar(500) DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `notifications` (
  `id` char(36) NOT NULL,
  `type` varchar(255) NOT NULL,
  `notifiable_type` varchar(255) NOT NULL,
  `notifiable_id` bigint(20) UNSIGNED NOT NULL,
  `data` text NOT NULL,
  `read_at` timestamp NULL DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `ccd_cliente_cuenta` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `ccd_cliente_id` bigint(20) UNSIGNED NOT NULL,
  `cliente_cuenta_id` bigint(20) UNSIGNED NOT NULL,
  `estado` enum('candidata','confirmada','en_revision') NOT NULL DEFAULT 'candidata',
  `metodo_verificacion` varchar(100) DEFAULT NULL,
  `evidencia` text DEFAULT NULL,
  `confirmado_por_user_id` bigint(20) UNSIGNED DEFAULT NULL,
  `confirmado_at` timestamp NULL DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `promesa_cuotas` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `promesa_id` bigint(20) UNSIGNED NOT NULL,
  `nro` int(10) UNSIGNED NOT NULL,
  `fecha` date NOT NULL,
  `monto` decimal(12,2) NOT NULL,
  `es_balon` tinyint(1) NOT NULL DEFAULT 0,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp()
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `promesa_operaciones` (
  `id` bigint(20) UNSIGNED NOT NULL,
  `promesa_id` bigint(20) UNSIGNED NOT NULL,
  `operacion` varchar(50) NOT NULL,
  `created_at` timestamp NULL DEFAULT current_timestamp(),
  `updated_at` timestamp NULL DEFAULT current_timestamp() ON UPDATE current_timestamp()
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

ALTER TABLE `asignar_clientes`
  ADD PRIMARY KEY (`id`),
  ADD KEY `asignar_clientes_numdoc_index` (`numdoc`),
  ADD KEY `asignar_clientes_operacion_index` (`operacion`),
  ADD KEY `wdbi_operacion_numdoc_fab5ca8d21ed` (`operacion`,`numdoc`),
  ADD KEY `asignar_clientes_numdoc_operacion_vigente_idx` (`numdoc`,`operacion`,`estado`,`fecha_solicitud`,`id`),
  ADD KEY `asignar_clientes_cuenta_vigente_idx` (`cliente_cuenta_id`,`estado`,`fecha_solicitud`,`id`),
  ADD KEY `asignar_clientes_estado_fecha_idx` (`estado`,`fecha_solicitud`,`id`),
  ADD KEY `asignar_clientes_solicitante_user_id_idx` (`solicitante_user_id`),
  ADD KEY `asignar_clientes_asesor_destino_user_id_idx` (`asesor_destino_user_id`),
  ADD KEY `asignar_clientes_aprobado_por_user_id_idx` (`aprobado_por_user_id`);

ALTER TABLE `ccd_archivos`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `ccd_archivos_path_unique` (`path`),
  ADD UNIQUE KEY `ccd_archivos_sha256_unique` (`sha256`);

ALTER TABLE `ccd_association_runs`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `ccd_association_runs_execution_unique` (`execution_id`),
  ADD KEY `ccd_association_runs_status_heartbeat_index` (`status`,`last_heartbeat_at`);

ALTER TABLE `ccd_clientes`
  ADD PRIMARY KEY (`id`),
  ADD KEY `ccd_clientes_ccd_archivo_id_foreign` (`ccd_archivo_id`),
  ADD KEY `ccd_clientes_numdoc_cosecha_index` (`numdoc`,`cosecha`),
  ADD KEY `ccd_clientes_cosecha_pdf_index` (`cosecha`,`pdf`),
  ADD KEY `ccd_clientes_cosecha_id_index` (`cosecha`,`id`);

ALTER TABLE `ccd_cliente_cuenta`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `ccd_cliente_cuenta_unique` (`ccd_cliente_id`,`cliente_cuenta_id`),
  ADD KEY `ccd_cliente_cuenta_confirmado_por_user_id_foreign` (`confirmado_por_user_id`),
  ADD KEY `ccd_cliente_cuenta_ccd_estado_index` (`ccd_cliente_id`,`estado`),
  ADD KEY `ccd_cliente_cuenta_cuenta_estado_index` (`cliente_cuenta_id`,`estado`);

ALTER TABLE `clientes_cuentas`
  ADD PRIMARY KEY (`id`),
  ADD KEY `idx_cc_numdoc_search` (`numdoc`,`entidad`,`moneda`,`deuda_total`,`deuda_capital`),
  ADD KEY `wdbi_operacion_e79562a6c235` (`operacion`),
  ADD KEY `wdbi_operacion_numdoc_updated_at_091ddf0ba4ea` (`operacion`,`numdoc`,`updated_at`);

ALTER TABLE `cliente_bloqueos`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `cliente_bloqueos_user_id_numdoc_unique` (`user_id`,`numdoc`),
  ADD KEY `cliente_bloqueos_numdoc_index` (`numdoc`);

ALTER TABLE `cna_solicitudes`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `cna_solicitudes_nro_carta_unique` (`nro_carta`),
  ADD KEY `cna_solicitudes_numdoc_index` (`numdoc`);

ALTER TABLE `migrations`
  ADD PRIMARY KEY (`id`);

ALTER TABLE `notifications`
  ADD PRIMARY KEY (`id`),
  ADD KEY `notifications_notifiable_type_notifiable_id_index` (`notifiable_type`,`notifiable_id`);

ALTER TABLE `pagos`
  ADD PRIMARY KEY (`id`),
  ADD KEY `fk_pagos_lote` (`lote_id`),
  ADD KEY `wdbi_operacion_fecha_81b66bcb9339` (`operacion`,`fecha`),
  ADD KEY `wdbi_numdoc_fecha_monto_pagado_efe9b6b35f35` (`numdoc`,`fecha`,`monto_pagado`),
  ADD KEY `wdbi_fecha_operacion_numdoc_monto_pagado_15dd9eed9eb1` (`fecha`,`operacion`,`numdoc`,`monto_pagado`);

ALTER TABLE `pagos_lotes`
  ADD PRIMARY KEY (`id`);

ALTER TABLE `promesas_pago`
  ADD PRIMARY KEY (`id`),
  ADD KEY `promesas_pago_user_id_foreign` (`user_id`),
  ADD KEY `promesas_pago_numdoc_index` (`numdoc`),
  ADD KEY `promesas_pago_operacion_index` (`operacion`),
  ADD KEY `promesas_pago_pre_aprobado_por_foreign` (`pre_aprobado_por`),
  ADD KEY `promesas_pago_aprobado_por_foreign` (`aprobado_por`),
  ADD KEY `promesas_pago_rechazado_por_foreign` (`rechazado_por`),
  ADD KEY `promesas_pago_workflow_estado_index` (`workflow_estado`);

ALTER TABLE `promesa_cuotas`
  ADD PRIMARY KEY (`id`),
  ADD KEY `promesa_cuotas_promesa_id_nro_index` (`promesa_id`,`nro`),
  ADD KEY `wdbi_promesa_id_fecha_nro_monto_ad26f8d07875` (`promesa_id`,`fecha`,`nro`,`monto`);

ALTER TABLE `promesa_operaciones`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `promesa_operaciones_promesa_id_operacion_unique` (`promesa_id`,`operacion`),
  ADD KEY `promesa_operaciones_operacion_index` (`operacion`);

ALTER TABLE `users`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `users_email_unique` (`email`),
  ADD KEY `users_supervisor_id_idx` (`supervisor_id`);

ALTER TABLE `asignar_clientes`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `ccd_archivos`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `ccd_association_runs`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `ccd_clientes`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `ccd_cliente_cuenta`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `clientes_cuentas`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `cliente_bloqueos`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `cna_solicitudes`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `migrations`
  MODIFY `id` int(10) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `pagos`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `pagos_lotes`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `promesas_pago`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `promesa_cuotas`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `promesa_operaciones`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `users`
  MODIFY `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT;

ALTER TABLE `asignar_clientes`
  ADD CONSTRAINT `asignar_clientes_aprobado_por_user_id_foreign` FOREIGN KEY (`aprobado_por_user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  ADD CONSTRAINT `asignar_clientes_asesor_destino_user_id_foreign` FOREIGN KEY (`asesor_destino_user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  ADD CONSTRAINT `asignar_clientes_cliente_cuenta_id_foreign` FOREIGN KEY (`cliente_cuenta_id`) REFERENCES `clientes_cuentas` (`id`) ON DELETE SET NULL,
  ADD CONSTRAINT `asignar_clientes_solicitante_user_id_foreign` FOREIGN KEY (`solicitante_user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL;

ALTER TABLE `ccd_clientes`
  ADD CONSTRAINT `ccd_clientes_ccd_archivo_id_foreign` FOREIGN KEY (`ccd_archivo_id`) REFERENCES `ccd_archivos` (`id`);

ALTER TABLE `ccd_cliente_cuenta`
  ADD CONSTRAINT `ccd_cliente_cuenta_ccd_cliente_id_foreign` FOREIGN KEY (`ccd_cliente_id`) REFERENCES `ccd_clientes` (`id`),
  ADD CONSTRAINT `ccd_cliente_cuenta_cliente_cuenta_id_foreign` FOREIGN KEY (`cliente_cuenta_id`) REFERENCES `clientes_cuentas` (`id`),
  ADD CONSTRAINT `ccd_cliente_cuenta_confirmado_por_user_id_foreign` FOREIGN KEY (`confirmado_por_user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL;

ALTER TABLE `cliente_bloqueos`
  ADD CONSTRAINT `cliente_bloqueos_user_id_foreign` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE CASCADE;

ALTER TABLE `pagos`
  ADD CONSTRAINT `fk_pagos_propia_lote` FOREIGN KEY (`lote_id`) REFERENCES `pagos_lotes` (`id`) ON DELETE SET NULL;

ALTER TABLE `promesas_pago`
  ADD CONSTRAINT `promesas_pago_aprobado_por_foreign` FOREIGN KEY (`aprobado_por`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  ADD CONSTRAINT `promesas_pago_pre_aprobado_por_foreign` FOREIGN KEY (`pre_aprobado_por`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  ADD CONSTRAINT `promesas_pago_rechazado_por_foreign` FOREIGN KEY (`rechazado_por`) REFERENCES `users` (`id`) ON DELETE SET NULL,
  ADD CONSTRAINT `promesas_pago_user_id_foreign` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE SET NULL;

ALTER TABLE `promesa_cuotas`
  ADD CONSTRAINT `promesa_cuotas_promesa_id_foreign` FOREIGN KEY (`promesa_id`) REFERENCES `promesas_pago` (`id`) ON DELETE CASCADE;

ALTER TABLE `promesa_operaciones`
  ADD CONSTRAINT `promesa_operaciones_promesa_id_foreign` FOREIGN KEY (`promesa_id`) REFERENCES `promesas_pago` (`id`) ON DELETE CASCADE;

CREATE TABLE `fondos` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `codigo` varchar(30) NOT NULL,
  `etiqueta` varchar(50) NOT NULL,
  `nombre_legal` varchar(150) NOT NULL,
  `cna_sufijo` varchar(10) DEFAULT NULL,
  `es_default` tinyint(1) NOT NULL DEFAULT 0,
  `activo` tinyint(1) NOT NULL DEFAULT 1,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `fondos_codigo_unique` (`codigo`),
  UNIQUE KEY `fondos_cna_sufijo_unique` (`cna_sufijo`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE `cosechas_fondos` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `cosecha` varchar(100) NOT NULL,
  `fondo_id` bigint(20) UNSIGNED NOT NULL,
  `activo` tinyint(1) NOT NULL DEFAULT 1,
  `observacion` varchar(255) DEFAULT NULL,
  `created_at` timestamp NULL DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `cosechas_fondos_cosecha_unique` (`cosecha`),
  KEY `cosechas_fondos_fondo_activo_index` (`fondo_id`,`activo`),
  CONSTRAINT `cosechas_fondos_fondo_id_foreign` FOREIGN KEY (`fondo_id`) REFERENCES `fondos` (`id`) ON DELETE RESTRICT ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
