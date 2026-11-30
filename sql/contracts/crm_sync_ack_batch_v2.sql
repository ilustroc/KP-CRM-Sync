-- Proposed additive Laravel migration. Select the intended schema explicitly.
-- Never installed remotely by the Rust consumer; crm_sync_ack_v1 is unchanged.
DELIMITER $$
CREATE PROCEDURE crm_sync_ack_batch_v2(IN p_epoch LONGTEXT, IN p_items LONGTEXT)
SQL SECURITY DEFINER
MODIFIES SQL DATA
main: BEGIN
    DECLARE v_done BOOLEAN DEFAULT FALSE;
    DECLARE v_owns_tx BOOLEAN DEFAULT FALSE;
    DECLARE v_idx INT;
    DECLARE v_table VARCHAR(64);
    DECLARE v_id BIGINT UNSIGNED;
    DECLARE v_revision CHAR(36);
    DECLARE v_current CHAR(36);
    DECLARE v_epoch CHAR(36);
    DECLARE v_active TINYINT;
    DECLARE v_status VARCHAR(32);
    DECLARE items CURSOR FOR SELECT idx, tabla, fila_id, revision
        FROM _kp_ack_v2 ORDER BY tabla, fila_id, revision;
    DECLARE CONTINUE HANDLER FOR NOT FOUND SET v_done = TRUE;
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        IF v_owns_tx THEN ROLLBACK; END IF;
        DROP TEMPORARY TABLE IF EXISTS _kp_ack_v2;
        RESIGNAL;
    END;

    -- CALL owns its transaction. Never allow an implicit commit of caller work.
    IF @@in_transaction THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'ACK v2 requires autocommit connection';
    END IF;
    IF p_epoch IS NULL OR CHAR_LENGTH(p_epoch) <> 36
       OR p_items IS NULL OR OCTET_LENGTH(p_items) > 131072
       OR NOT JSON_VALID(p_items) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Invalid ACK v2 envelope';
    END IF;
    IF JSON_TYPE(p_items) <> 'ARRAY' OR JSON_LENGTH(p_items) NOT BETWEEN 1 AND 500 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'ACK v2 requires 1..500 items';
    END IF;
    -- Validate unbounded text BEFORE casts: JSON_TABLE conversion warnings must
    -- never truncate an identity into a different valid dirty key.
    IF EXISTS (
        SELECT 1 FROM JSON_TABLE(p_items, '$[*]' COLUMNS (
            idx FOR ORDINALITY,
            tabla LONGTEXT PATH '$.tabla' ERROR ON EMPTY ERROR ON ERROR,
            fila_id LONGTEXT PATH '$.fila_id' ERROR ON EMPTY ERROR ON ERROR,
            revision LONGTEXT PATH '$.revision' ERROR ON EMPTY ERROR ON ERROR
        )) j WHERE tabla IS NULL OR BINARY tabla NOT IN ('users','clientes_cuentas','asignar_clientes')
           OR JSON_TYPE(JSON_EXTRACT(p_items,CONCAT('$[',idx-1,'].fila_id'))) <> 'STRING'
           OR fila_id IS NULL OR fila_id NOT REGEXP '^[1-9][0-9]{0,19}$'
           OR (CHAR_LENGTH(fila_id)=20 AND BINARY fila_id > BINARY '18446744073709551615')
           OR revision IS NULL OR CHAR_LENGTH(revision) <> 36
    ) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Invalid ACK v2 item';
    END IF;
    CREATE TEMPORARY TABLE _kp_ack_v2 (
        idx INT PRIMARY KEY,
        tabla VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        fila_id BIGINT UNSIGNED NOT NULL,
        revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        status VARCHAR(32) NOT NULL DEFAULT 'pending_retry',
        current_revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL,
        UNIQUE KEY (tabla,fila_id,revision)
    ) ENGINE=InnoDB;
    INSERT INTO _kp_ack_v2(idx,tabla,fila_id,revision)
    SELECT idx,tabla,CAST(fila_id AS UNSIGNED),revision
    FROM JSON_TABLE(p_items, '$[*]' COLUMNS (
        idx FOR ORDINALITY,
        tabla LONGTEXT PATH '$.tabla', fila_id LONGTEXT PATH '$.fila_id',
        revision LONGTEXT PATH '$.revision'
    )) j;

    -- ACK compares current locked identities, not the business-read snapshot.
    -- State stays locked across the whole batch even at READ COMMITTED.
    SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
    START TRANSACTION;
    SET v_owns_tx=TRUE;
    SET v_epoch=NULL, v_active=0;
    SELECT epoch,capture_active INTO v_epoch,v_active
        FROM crm_sync_state WHERE id=1 LOCK IN SHARE MODE;
    IF v_epoch IS NULL OR BINARY v_epoch <> BINARY p_epoch OR v_active <> 1 THEN
        UPDATE _kp_ack_v2 SET status='pending_epoch_check';
    ELSE
        SET v_done=FALSE;
        OPEN items;
        ack_loop: LOOP
            FETCH items INTO v_idx,v_table,v_id,v_revision;
            IF v_done THEN LEAVE ack_loop; END IF;
            SET v_current=NULL;
            -- A nested handler keeps a missing dirty key from ending the cursor.
            BEGIN
                DECLARE CONTINUE HANDLER FOR NOT FOUND SET v_current=NULL;
                SELECT revision INTO v_current FROM crm_sync_dirty
                  WHERE tabla=v_table AND BINARY tabla=BINARY v_table AND fila_id=v_id FOR UPDATE;
            END;
            IF v_current IS NULL THEN
                SET v_status='already_absent';
            ELSEIF BINARY v_current <> BINARY v_revision THEN
                SET v_status='superseded';
            ELSE
                DELETE FROM crm_sync_dirty WHERE tabla=v_table AND BINARY tabla=BINARY v_table AND fila_id=v_id
                    AND BINARY revision=BINARY v_revision;
                IF ROW_COUNT() <> 1 THEN
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'ACK v2 exact delete failed';
                END IF;
                SET v_status='confirmed';
            END IF;
            UPDATE _kp_ack_v2 SET status=v_status,current_revision=v_current WHERE idx=v_idx;
        END LOOP;
        CLOSE items;
    END IF;
    COMMIT;
    -- Results are sent only after durable ACK. A lost response is retriable.
    SELECT 2 AS contract_version, idx, p_epoch AS epoch,
        CONVERT(tabla USING utf8mb4) AS tabla, CAST(fila_id AS CHAR) AS fila_id,
        CONVERT(revision USING utf8mb4) AS revision, status,
        CONVERT(current_revision USING utf8mb4) AS current_revision
        FROM _kp_ack_v2 ORDER BY idx;
    DROP TEMPORARY TABLE _kp_ack_v2;
END$$
DELIMITER ;
