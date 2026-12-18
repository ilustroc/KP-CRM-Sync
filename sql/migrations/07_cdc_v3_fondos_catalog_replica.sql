-- ============================================================================
-- KP CRM Sync V3 — Migración Idempotente de Réplica VPS (`kp_crm_replica`)
-- Incorpora tablas catálogo `fondos` (padre) y `cosechas_fondos` (hija)
-- Compatibilidad estricta con `verify_replica_v3_schema` y `SchemaV3Audit`:
--   - Engine InnoDB, utf8mb4_unicode_ci, ROW_FORMAT=DYNAMIC.
--   - PRIMARY KEY (`id`) únicamente (SIN índices UNIQUE secundarios).
--   - Sin restricciones FK físicas en réplica (integridad referencial garantizada
--     por orden topológico de KP-CRM-Sync y `validate_replica_integrity_16`).
--   - NO altera `kp_reportes.asignaciones_cosechas_fechas` ni vistas existentes.
-- ============================================================================

USE `kp_crm_replica`;
SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `kp_crm_replica`.`fondos` (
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

CREATE TABLE IF NOT EXISTS `kp_crm_replica`.`cosechas_fondos` (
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
