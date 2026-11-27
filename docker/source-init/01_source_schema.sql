-- ============================================================================
-- Inicialización de Origen MariaDB (Simulación Hostinger)
-- ============================================================================

CREATE DATABASE IF NOT EXISTS `u480021566_kpinvest_bd`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE DATABASE IF NOT EXISTS `u480021566_prueba`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

GRANT ALL PRIVILEGES ON `u480021566_kpinvest_bd`.* TO 'kp_sync_source'@'%';
GRANT ALL PRIVILEGES ON `u480021566_prueba`.* TO 'kp_sync_source'@'%';
FLUSH PRIVILEGES;

USE `u480021566_kpinvest_bd`;

-- 1. users
CREATE TABLE IF NOT EXISTS `users` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `name` varchar(255) NOT NULL,
  `email` varchar(255) NOT NULL,
  `role` enum('administrador','supervisor','asesor','sistemas','soporte','usuario') NOT NULL DEFAULT 'usuario',
  `supervisor_id` bigint(20) UNSIGNED DEFAULT NULL,
  `email_verified_at` timestamp NULL DEFAULT NULL,
  `password` varchar(255) NOT NULL,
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

-- 4. crm_sync_dirty (Contrato provisional CDC)
CREATE TABLE IF NOT EXISTS `crm_sync_dirty` (
  `id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `tabla` varchar(64) NOT NULL,
  `fila_id` varchar(64) NOT NULL,
  `accion` enum('INSERT','UPDATE','DELETE') NOT NULL,
  `revision_id` varchar(64) NOT NULL,
  `created_at_utc` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (`id`),
  KEY `idx_tabla_id` (`tabla`, `id`),
  KEY `idx_created` (`created_at_utc`),
  UNIQUE KEY `unique_revision` (`tabla`, `revision_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
