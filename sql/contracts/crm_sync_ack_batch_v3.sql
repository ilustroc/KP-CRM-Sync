-- ============================================================================
-- KP CRM Sync V3 - CDC-16 Stored Procedure crm_sync_ack_batch_v3 (MariaDB)
-- Fuente autoritativa: kpinvest-crm-app commit 6166156
-- ============================================================================
DROP PROCEDURE IF EXISTS `crm_sync_ack_batch_v3`;
DELIMITER $$
CREATE PROCEDURE `crm_sync_ack_batch_v3`(
    IN p_epoch LONGTEXT CHARACTER SET utf8mb4,
    IN p_items LONGTEXT CHARACTER SET utf8mb4
) MODIFIES SQL DATA SQL SECURITY DEFINER
BEGIN
    DECLARE owns_tx BOOLEAN DEFAULT FALSE;
    DECLARE owns_items BOOLEAN DEFAULT FALSE;
    DECLARE owns_current BOOLEAN DEFAULT FALSE;
    DECLARE active_epoch CHAR(36) DEFAULT NULL;
    DECLARE active_capture TINYINT DEFAULT 0;
    DECLARE CONTINUE HANDLER FOR NOT FOUND SET active_epoch = NULL;
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        IF owns_tx THEN ROLLBACK; END IF;
        IF owns_current THEN DROP TEMPORARY TABLE _kp_ack_current_v3; END IF;
        IF owns_items THEN DROP TEMPORARY TABLE _kp_ack_items_v3; END IF;
        RESIGNAL;
    END;

    IF @@in_transaction OR NOT @@autocommit THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'ACK v3 requires autocommit connection';
    END IF;
    IF p_epoch IS NULL OR OCTET_LENGTH(p_epoch) <> 36
       OR BINARY p_epoch NOT REGEXP '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
       OR p_items IS NULL OR OCTET_LENGTH(p_items) > 524288 OR NOT JSON_VALID(p_items) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Invalid ACK v3 envelope';
    END IF;
    IF JSON_TYPE(p_items) <> 'ARRAY' OR JSON_LENGTH(p_items) NOT BETWEEN 1 AND 500 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'ACK v3 requires 1..500 items';
    END IF;

    -- Validate raw JSON types, limits and allowlist before converting to indexed types.
    IF EXISTS (
        SELECT 1 FROM JSON_TABLE(p_items, '$[*]' COLUMNS (
            idx FOR ORDINALITY,
            tabla LONGTEXT PATH '$.tabla' ERROR ON EMPTY ERROR ON ERROR,
            tipo_clave LONGTEXT PATH '$.tipo_clave' ERROR ON EMPTY ERROR ON ERROR,
            fila_id LONGTEXT PATH '$.fila_id' ERROR ON EMPTY ERROR ON ERROR,
            revision LONGTEXT PATH '$.revision' ERROR ON EMPTY ERROR ON ERROR
        )) j
        WHERE JSON_LENGTH(JSON_EXTRACT(p_items, CONCAT('$[', idx-1, ']'))) <> 4
           OR COALESCE(JSON_TYPE(JSON_EXTRACT(p_items, CONCAT('$[', idx-1, '].tabla'))), '') <> 'STRING'
           OR COALESCE(JSON_TYPE(JSON_EXTRACT(p_items, CONCAT('$[', idx-1, '].tipo_clave'))), '') <> 'STRING'
           OR COALESCE(JSON_TYPE(JSON_EXTRACT(p_items, CONCAT('$[', idx-1, '].fila_id'))), '') <> 'STRING'
           OR COALESCE(JSON_TYPE(JSON_EXTRACT(p_items, CONCAT('$[', idx-1, '].revision'))), '') <> 'STRING'
           OR NOT (
               (BINARY tabla = 'notifications' AND BINARY tipo_clave = 'text'
                   AND CHAR_LENGTH(fila_id) <= 36 AND OCTET_LENGTH(fila_id) <= 144
                   AND BINARY fila_id = BINARY RTRIM(fila_id))
               OR (BINARY tabla IN ('migrations','users','clientes_cuentas','ccd_archivos','pagos_lotes','ccd_association_runs','asignar_clientes','cliente_bloqueos','cna_solicitudes','ccd_clientes','pagos','promesas_pago','ccd_cliente_cuenta','promesa_cuotas','promesa_operaciones','fondos','cosechas_fondos') AND BINARY tipo_clave = 'uint'
                   AND BINARY fila_id REGEXP '^(0|[1-9][0-9]{0,19})$'
                   AND BINARY fila_id NOT REGEXP '[^0-9]'
                   AND (CHAR_LENGTH(fila_id) < 20 OR BINARY fila_id <= '18446744073709551615')
                   AND (BINARY tabla <> 'migrations' OR CHAR_LENGTH(fila_id) < 10
                       OR (CHAR_LENGTH(fila_id) = 10 AND BINARY fila_id <= '4294967295')))
           )
           OR OCTET_LENGTH(revision) <> 36
           OR BINARY revision NOT REGEXP '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
    ) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Invalid ACK v3 item';
    END IF;

    CREATE TEMPORARY TABLE _kp_ack_items_v3 (
        idx INT NOT NULL PRIMARY KEY,
        tabla VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        tipo_clave VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        fila_id VARCHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
        revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        UNIQUE KEY ack_key_v3 (tabla, tipo_clave, fila_id)
    ) ENGINE=InnoDB;
    SET owns_items = TRUE;
    INSERT INTO _kp_ack_items_v3 (idx, tabla, tipo_clave, fila_id, revision)
    SELECT idx, tabla, tipo_clave, fila_id, revision
    FROM JSON_TABLE(p_items, '$[*]' COLUMNS (
        idx FOR ORDINALITY,
        tabla LONGTEXT PATH '$.tabla', tipo_clave LONGTEXT PATH '$.tipo_clave',
        fila_id LONGTEXT PATH '$.fila_id', revision LONGTEXT PATH '$.revision'
    )) j;
    CREATE TEMPORARY TABLE _kp_ack_current_v3 (
        idx INT NOT NULL PRIMARY KEY,
        fila_id VARCHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
        revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL
    ) ENGINE=InnoDB;
    SET owns_current = TRUE;

    SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
    START TRANSACTION;
    SET owns_tx = TRUE;
    SELECT epoch, capture_active INTO active_epoch, active_capture
    FROM crm_sync_state_v3 WHERE id = 1 LOCK IN SHARE MODE;

    IF active_capture = 1 AND BINARY active_epoch = BINARY p_epoch THEN
        INSERT INTO _kp_ack_current_v3 (idx, fila_id, revision)
        SELECT a.idx, d.fila_id, d.revision
        FROM _kp_ack_items_v3 a FORCE INDEX (ack_key_v3)
        STRAIGHT_JOIN crm_sync_dirty_v3 d FORCE INDEX (PRIMARY)
          ON d.tabla = a.tabla AND d.tipo_clave = a.tipo_clave AND d.fila_id = a.fila_id
        ORDER BY a.tabla, a.tipo_clave, a.fila_id FOR UPDATE;

        -- Use bounded PK deletes. On MariaDB 11.8.9 an exception raised
        -- from a trigger in a multi-table DELETE bypassed the handler.
        BEGIN
            DECLARE done BOOLEAN DEFAULT FALSE;
            DECLARE item_table VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin;
            DECLARE item_kind VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin;
            DECLARE item_id VARCHAR(36) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
            DECLARE item_revision CHAR(36) CHARACTER SET ascii COLLATE ascii_bin;
            DECLARE matches CURSOR FOR
                SELECT a.tabla, a.tipo_clave, a.fila_id, a.revision
                FROM _kp_ack_items_v3 a JOIN _kp_ack_current_v3 c USING (idx)
                WHERE BINARY c.fila_id = BINARY a.fila_id AND BINARY c.revision = BINARY a.revision
                ORDER BY a.tabla, a.tipo_clave, a.fila_id;
            DECLARE CONTINUE HANDLER FOR NOT FOUND SET done=TRUE;
            OPEN matches;
            ack_loop: LOOP
                FETCH matches INTO item_table, item_kind, item_id, item_revision;
                IF done THEN LEAVE ack_loop; END IF;
                DELETE FROM crm_sync_dirty_v3
                WHERE tabla=item_table AND tipo_clave=item_kind AND fila_id=item_id
                  AND BINARY fila_id=BINARY item_id AND BINARY revision=BINARY item_revision;
                IF ROW_COUNT() <> 1 THEN
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'ACK v3 exact delete failed';
                END IF;
            END LOOP;
            CLOSE matches;
        END;
    END IF;
    COMMIT;
    SET owns_tx = FALSE;

    SELECT 3 AS contract_version, a.idx, p_epoch AS epoch, a.tabla, a.tipo_clave, a.fila_id, a.revision,
        CASE
            WHEN active_epoch IS NULL OR active_capture <> 1 OR BINARY active_epoch <> BINARY p_epoch
                THEN 'pending_epoch_check'
            WHEN c.idx IS NULL THEN 'already_absent'
            WHEN BINARY c.fila_id <> BINARY a.fila_id OR BINARY c.revision <> BINARY a.revision THEN 'superseded'
            ELSE 'confirmed'
        END AS status,
        c.revision AS current_revision, c.fila_id AS current_fila_id
    FROM _kp_ack_items_v3 a LEFT JOIN _kp_ack_current_v3 c USING (idx) ORDER BY a.idx;
    DROP TEMPORARY TABLE _kp_ack_current_v3;
    DROP TEMPORARY TABLE _kp_ack_items_v3;
END$$
DELIMITER ;
