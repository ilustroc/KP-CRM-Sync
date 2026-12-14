-- ============================================================================
-- KP INVEST - RUST-PROD-02: Migración no destructiva para incorporar users.email
-- Destino: kp_crm_replica.users (MySQL 8.0 VPS)
--
-- Propiedades:
--   - Idempotente (verifica information_schema antes de alterar).
--   - No destructiva (no recrea tablas ni genera correos ficticios).
--   - Compatible con usuarios existentes (DEFAULT NULL previo al backfill).
--   - Mantiene estrictamente excluidos password, remember_token y email_verified_at.
-- ============================================================================

SET @target_schema := DATABASE();

SET @col_exists := (
    SELECT COUNT(*)
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = @target_schema
      AND TABLE_NAME = 'users'
      AND COLUMN_NAME = 'email'
);

SET @ddl_col := IF(
    @col_exists = 0,
    CONCAT(
        'ALTER TABLE `', @target_schema, '`.`users` ',
        'ADD COLUMN `email` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL AFTER `name`'
    ),
    'SELECT ''users.email ya existe'' AS status'
);
PREPARE stmt_col FROM @ddl_col;
EXECUTE stmt_col;
DEALLOCATE PREPARE stmt_col;

SET @idx_exists := (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = @target_schema
      AND TABLE_NAME = 'users'
      AND INDEX_NAME = 'users_email_idx'
);

SET @ddl_idx := IF(
    @idx_exists = 0,
    CONCAT(
        'ALTER TABLE `', @target_schema, '`.`users` ADD KEY `users_email_idx` (`email`)'
    ),
    'SELECT ''users_email_idx ya existe'' AS status'
);
PREPARE stmt_idx FROM @ddl_idx;
EXECUTE stmt_idx;
DEALLOCATE PREPARE stmt_idx;
