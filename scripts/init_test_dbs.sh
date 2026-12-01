#!/usr/bin/env bash
set -euo pipefail

# Inicializa en Docker/CI tanto el laboratorio v1/v2 como el nuevo entorno CDC-16 (RUST-16).
# Requiere mariadb en 127.0.0.1:13306 y mysql en 127.0.0.1:23306.

SOURCE_HOST="${SOURCE_HOST:-127.0.0.1}"
SOURCE_PORT="${SOURCE_PORT:-13306}"
TARGET_HOST="${TARGET_HOST:-127.0.0.1}"
TARGET_PORT="${TARGET_PORT:-23306}"

# 1. MariaDB Origen: esquema v1/v2 + laboratorio u480021566_prueba + esquema CDC-16 kp_crm_cdc16_testing
mariadb -h "$SOURCE_HOST" -P "$SOURCE_PORT" -u root -proot_source_pass <<'SQL'
SOURCE docker/source-init/01_source_schema.sql;
SOURCE docker/source-init/02_synthetic_seed.sql;
SOURCE sql/contracts/crm_sync_ack_batch_v2.sql;
SOURCE docker/source-init/04_ack_consumer_grants.sql;
SQL

sed 's/USE `u480021566_kpinvest_bd`;/USE `u480021566_prueba`;/' docker/source-init/01_source_schema.sql > /tmp/lab_v2.sql
mariadb -h "$SOURCE_HOST" -P "$SOURCE_PORT" -u root -proot_source_pass <<'SQL'
SOURCE /tmp/lab_v2.sql;
SOURCE sql/contracts/crm_sync_ack_batch_v2.sql;
CREATE USER IF NOT EXISTS 'kp_lab'@'%' IDENTIFIED BY 'lab_fixture_only';
GRANT SELECT, INSERT, UPDATE, DELETE, EXECUTE ON `u480021566_prueba`.* TO 'kp_lab'@'%';
FLUSH PRIVILEGES;
SQL
rm -f /tmp/lab_v2.sql

mariadb -h "$SOURCE_HOST" -P "$SOURCE_PORT" -u root -proot_source_pass <<'SQL'
CREATE DATABASE IF NOT EXISTS `kp_crm_cdc16_testing` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE `kp_crm_cdc16_testing`;
SOURCE tests/fixtures/cdc16/source.sql;
SOURCE sql/contracts/cdc16_source_v3_install.sql;
SOURCE sql/contracts/crm_sync_ack_batch_v3.sql;
GRANT ALL PRIVILEGES ON `kp_crm_cdc16_testing`.* TO 'kp_sync_source'@'%';
CREATE USER IF NOT EXISTS 'kp_lab_v16'@'%' IDENTIFIED BY 'lab_v16_fixture_only';
GRANT SELECT, INSERT, UPDATE, DELETE, EXECUTE ON `kp_crm_cdc16_testing`.* TO 'kp_lab_v16'@'%';
FLUSH PRIVILEGES;
SQL

# 2. MySQL Destino: réplica v1/v2 + piloto 3 tablas + nuevo piloto candidato 16 tablas (v16)
mysql -h "$TARGET_HOST" -P "$TARGET_PORT" -u root -proot_target_pass <<'SQL'
SOURCE docker/target-init/01_kp_crm_replica.sql;
SOURCE docker/target-init/02_kp_control.sql;
SOURCE docker/target-init/03_kp_reportes.sql;
SOURCE sql/pilot/01_pilot_target_schema.sql;
SOURCE sql/pilot/02_pilot_control_schema.sql;
SOURCE sql/pilot/04_pilot_v3_integrity_and_contract_migration.sql;
SOURCE sql/pilot_v16/01_pilot_v16_target_schema.sql;
SOURCE sql/pilot_v16/02_pilot_v16_control_schema.sql;
SOURCE sql/reports_v16/01_lab_reports_schema.sql;
SOURCE sql/reports_v16/02_sp_refresh_nuevo_gestor_202612_lab.sql;
SOURCE sql/reports_v16/03_sp_refresh_nuevo_gestor_incremental_202612.sql;
SOURCE sql/reports_v16/04_lab_reports_grants.sql;
SOURCE docker/target-init/04_grants.sql;
SQL

echo "Esquemas v1/v2 y CDC-16 v3 inicializados correctamente."
