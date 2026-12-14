#!/usr/bin/env bash
# ==============================================================================
# Procedimiento de Rollback Inmediato: KP CRM Sync V3 (Rust) -> V2.1 (Python)
# ==============================================================================
set -euo pipefail

echo "=========================================================="
echo "Iniciando Rollback a KP CRM Sync Python V2.1"
echo "Fecha UTC: $(date -u)"
echo "=========================================================="

# 1. Detener temporizador y servicio Rust V3
echo "[1/5] Deteniendo servicio y timer de Rust V3..."
systemctl stop kp-crm-sync-v3.timer || true
systemctl stop kp-crm-sync-v3.service || true
systemctl disable kp-crm-sync-v3.timer || true

# 2. Verificar que no hayan quedado procesos Rust colgados ni lock local
echo "[2/5] Verificando procesos activos..."
pkill -f kp-crm-sync || true
rm -f /run/kp-crm-sync/kp-crm-sync-v3.lock || true

# 3. Limpiar bloqueos de sincronización si quedaron retenidos
echo "[3/5] Liberando bloqueos residuales en MySQL..."
mysql -e "DELETE FROM kp_control.crm_sync_locks WHERE lock_name IN ('kp_crm_sync_lock', 'kp_sync:u480021566_kpinvest_bd:kp_crm_replica');" || true
mysql -e "SELECT RELEASE_LOCK('kp_crm_sync_lock'), RELEASE_LOCK('kp_reportes_asignaciones_carga');" || true

# 4. Verificar integridad de réplica y túnel SSH a Hostinger
echo "[4/5] Verificando túnel SSH a Hostinger..."
systemctl is-active --quiet kp-hostinger-tunnel.service || systemctl restart kp-hostinger-tunnel.service

# 5. Reactivar temporizador del sincronizador Python V2.1
echo "[5/5] Reactivando temporizador Python V2.1..."
systemctl enable kp-crm-sync.timer
systemctl start kp-crm-sync.timer
systemctl status kp-crm-sync.timer --no-pager

echo "=========================================================="
echo "Rollback completado con éxito. Python V2.1 está activo."
echo "=========================================================="
