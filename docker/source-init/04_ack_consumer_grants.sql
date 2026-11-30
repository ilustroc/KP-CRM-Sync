-- Disposable fixture only: prove ACK works without granting consumer DELETE.
CREATE USER IF NOT EXISTS 'kp_ack_consumer'@'%' IDENTIFIED BY 'ack_fixture_only';
GRANT SELECT ON u480021566_kpinvest_bd.crm_sync_dirty TO 'kp_ack_consumer'@'%';
GRANT SELECT ON u480021566_kpinvest_bd.crm_sync_state TO 'kp_ack_consumer'@'%';
GRANT EXECUTE ON PROCEDURE u480021566_kpinvest_bd.crm_sync_ack_batch_v2 TO 'kp_ack_consumer'@'%';
