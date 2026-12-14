#!/bin/bash
set -euo pipefail
# The contract is mounted read-only by compose, for local disposable fixtures only.
mariadb -uroot -p"${MARIADB_ROOT_PASSWORD}" u480021566_kpinvest_bd < /contracts/crm_sync_ack_batch_v2.sql
