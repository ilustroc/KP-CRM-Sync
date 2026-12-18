-- ============================================================================
-- KP CRM Sync V3 - CDC-16 Rollback de captura v3 en MariaDB origen
-- Desactiva capture_active=0 y elimina únicamente los 48 triggers crm_cdc_v3_*.
-- Preserva crm_sync_dirty_v3, crm_sync_state_v3, crm_sync_ack_batch_v3 y v1/v2.
-- ============================================================================

UPDATE `crm_sync_state_v3` SET `capture_active` = 0 WHERE `id` = 1;

DROP TRIGGER IF EXISTS `crm_cdc_v3_migrations_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_migrations_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_migrations_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_users_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_users_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_users_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_clientes_cuentas_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_clientes_cuentas_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_clientes_cuentas_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_archivos_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_archivos_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_archivos_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_lotes_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_lotes_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_lotes_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_association_runs_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_association_runs_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_association_runs_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_asignar_clientes_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_asignar_clientes_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_asignar_clientes_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cliente_bloqueos_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cliente_bloqueos_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cliente_bloqueos_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cna_solicitudes_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cna_solicitudes_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cna_solicitudes_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_clientes_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_clientes_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_clientes_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_pagos_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesas_pago_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesas_pago_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesas_pago_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_notifications_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_notifications_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_notifications_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_cliente_cuenta_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_cliente_cuenta_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_ccd_cliente_cuenta_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_cuotas_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_cuotas_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_cuotas_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_operaciones_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_operaciones_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_promesa_operaciones_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_bd`;
