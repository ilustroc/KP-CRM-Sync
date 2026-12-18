-- ============================================================================
-- KP CRM Sync V3 — Rollback de `fondos` y `cosechas_fondos` en CDC v3
--
-- Secuencia de reversión:
--   1. Detener `kp-crm-sync-rust.timer` en el VPS.
--   2. Ejecutar la Sección A en Hostinger (`u480021566_kpinvest_bd`).
--   3. Ejecutar la Sección B en VPS (`kp_control_crm_sync`).
--   4. Restaurar el binario Rust anterior y reactivar `kp-crm-sync-rust.timer`.
-- ============================================================================

-- ---- SECCIÓN A: Hostinger (`u480021566_kpinvest_bd`) ----
DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_cosechas_fondos_bd`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_ai`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_au`;
DROP TRIGGER IF EXISTS `crm_cdc_v3_fondos_bd`;

DELETE FROM `crm_sync_dirty_v3`
WHERE `tabla` IN ('fondos', 'cosechas_fondos');

UPDATE `crm_sync_state_v3`
SET `manifest_sha256` = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c'
WHERE `id` = 1;

-- ---- SECCIÓN B: VPS (`kp_control_crm_sync` / opcional `kp_crm_replica`) ----
-- UPDATE `kp_control_crm_sync`.`crm_sync_state_local`
-- SET `manifest_sha256` = '65002982193c44f0fc71c4547354400ff9054e399ab416d80d76c32b6448223c'
-- WHERE `id` = 1;
--
-- Las tablas `kp_crm_replica.fondos` y `kp_crm_replica.cosechas_fondos` son puramente
-- aditivas y pueden conservarse o eliminarse opcionalmente en orden hija -> padre:
-- DROP TABLE IF EXISTS `kp_crm_replica`.`cosechas_fondos`;
-- DROP TABLE IF EXISTS `kp_crm_replica`.`fondos`;
