-- ============================================================================
-- KP INVEST - RUST-PROD-02: Reversión controlada de users.email en réplica
-- Destino: kp_crm_replica.users (MySQL 8.0 VPS)
-- Nota: Ejecutar únicamente después de revertir el binario y el manifiesto CDC
--       al SHA-256 anterior (148abc84107eb0d99c14ce0ea04f1fc0d7b8c2c990e1a1734b235c40f46ded9f).
-- ============================================================================

SET @target_schema := DATABASE();

SET @idx_exists := (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = @target_schema
      AND TABLE_NAME = 'users'
      AND INDEX_NAME = 'users_email_idx'
);

SET @ddl_idx := IF(
    @idx_exists > 0,
    CONCAT('ALTER TABLE `', @target_schema, '`.`users` DROP KEY `users_email_idx`'),
    'SELECT ''users_email_idx no existe'' AS status'
);
PREPARE stmt_idx FROM @ddl_idx;
EXECUTE stmt_idx;
DEALLOCATE PREPARE stmt_idx;

SET @col_exists := (
    SELECT COUNT(*)
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = @target_schema
      AND TABLE_NAME = 'users'
      AND COLUMN_NAME = 'email'
);

SET @ddl_col := IF(
    @col_exists > 0,
    CONCAT('ALTER TABLE `', @target_schema, '`.`users` DROP COLUMN `email`'),
    'SELECT ''users.email no existe'' AS status'
);
PREPARE stmt_col FROM @ddl_col;
EXECUTE stmt_col;
DEALLOCATE PREPARE stmt_col;
