#!/usr/bin/env bash
set -euo pipefail

# ============================================================================
# KP INVEST - RUST-PROD-05 | Benchmark SQL Power Query + Concurrencia CDC
# Mide sobre volumen productivo sintÃ©tico (238,712 registros + 250,813 cuentas):
#   1. EXPLAIN y EXPLAIN ANALYZE de vw_asignaciones_powerquery
#   2. Latencia de escritura incremental (simulando batch CDC cada 5 min) en reposo
#   3. Latencia de la misma escritura concurrente con 2 lecturas completas de Power Query
#   4. Lectura completa simple y 2x concurrente + mÃ©tricas de memoria InnoDB
# ============================================================================

MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-23306}"
MYSQL_USER="${MYSQL_USER:-root}"
MYSQL_PASS="${MYSQL_PASS:-root_target_pass}"
OUT_DIR="${OUT_DIR:-target/powerquery-results}"
mkdir -p "$OUT_DIR"

MYSQL_CMD=(docker run --rm -i --network host mysql:8.0 mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "-p${MYSQL_PASS}")

echo "[PQ-BENCH] Creando base temporal aislada kp_pq_bench_ci (238,712 filas + 250,813 cuentas)..."
"${MYSQL_CMD[@]}" <<'SQL'
DROP DATABASE IF EXISTS kp_pq_bench_ci;
CREATE DATABASE kp_pq_bench_ci CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE kp_pq_bench_ci;

CREATE TABLE asignaciones LIKE kp_reportes_v16_test.asignaciones;
CREATE TABLE asignaciones_cosechas_fechas LIKE kp_reportes_v16_test.asignaciones_cosechas_fechas;
CREATE TABLE asignaciones_gestiones_mensuales LIKE kp_reportes_v16_test.asignaciones_gestiones_mensuales;
CREATE TABLE asignaciones_pagos_anuales_pq LIKE kp_reportes_v16_test.asignaciones_pagos_anuales_pq;
CREATE TABLE asignaciones_pagos_resumen_pq LIKE kp_reportes_v16_test.asignaciones_pagos_resumen_pq;
CREATE TABLE asignaciones_cuentas_apertura LIKE kp_reportes_v16_test.asignaciones_cuentas_apertura;

INSERT INTO asignaciones_cosechas_fechas (ENTIDAD, COSECHA, FECHA_COMPRA)
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 29)
SELECT 'ENT_BENCH', CONCAT('COSECHA_', n), DATE_ADD('2022-01-15', INTERVAL n MONTH) FROM seq;

SET SESSION cte_max_recursion_depth = 300000;
INSERT INTO asignaciones (
  PERIODO, CADENA, DOCUMENTO, TITULAR, FLG_CLIENTES, FLG_CUENTAS, TIPO_MONTO, ANIO_CASTIGO,
  DEPARTAMENTO, ZONA, R_KAPITAL, EDAD, SEXO, ESTADO_CIVIL, SEGMENTO, SUBSEGMENTO,
  MC, SITUACION, MEJOR_REACCION, ULTIMA_GESTION, MEJOR_GESTION_NOVIEMBRE,
  CEL1, CEL2, CEL3, ORIGEN, ENTIDAD, COSECHA, CANAL, T_CANAL,
  GESTOR_ASIGNADO, NUEVO_GESTOR, META, DEUDA_CAPITAL, INTERES, DEUDA_TOTAL, ACUM_PAGO, ESTADO_PAGO
)
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 238712)
SELECT
  202612, CONCAT(LPAD(n, 8, '0'), '-ENT_BENCH-COSECHA_', ((n-1)%29)+1),
  LPAD(n, 8, '0'), CONCAT('TITULAR ', n), 1, IF(n <= 12101, 2, 1), 'MEDIANO', 2022,
  'LIMA', 'LIMA METRO', '1001-5000', 38, 'M', 'SOLTERO', NULL, NULL,
  'CD+', 'VIENEN PAGANDO', 'NEGOCIACION', 'NEGOCIACION', 'NEGOCIACION',
  '999888777', NULL, NULL, 'CARTERA', 'ENT_BENCH', CONCAT('COSECHA_', ((n-1)%29)+1),
  IF(n%10=0, 'EXTERNO', 'INTERNO'),
  IF(n%10=0, 'OUT', IF(n%50=0, 'JUDICIAL', 'KP INVEST')),
  'Akemy Flores', 'Akemy Flores', 150.25, 3759.25, 120.00, 3879.25, 500.00, 'NOV26'
FROM seq;

INSERT INTO asignaciones_gestiones_mensuales (PERIODO, REPORTE_ID, PERIODO_GESTION, MEJOR_REACCION, ULTIMA_GESTION, MEJOR_GESTION_MES_ANT)
SELECT PERIODO, ID, 202611, 'NEGOCIACION', 'NEGOCIACION', 'NEGOCIACION'
FROM asignaciones WHERE PERIODO = 202612;

INSERT INTO asignaciones_pagos_resumen_pq (
  PERIODO, REPORTE_ID, ACUM_ANIOS_COMPLETOS, ACUM_PARCIAL_VENTANA,
  PAG_M6, PAG_M5, PAG_M4, PAG_M3, PAG_M2, PAG_M1, ACUM_PAGO, ETIQUETA_ESTADO_M1
)
SELECT PERIODO, ID, 100.00, 150.00, 0.00, 0.00, 0.00, 50.00, 100.00, 100.00, 500.00, 'NOV26'
FROM asignaciones WHERE PERIODO = 202612;

INSERT INTO asignaciones_cuentas_apertura (periodo, reporte_id, cuenta_id, numdoc, operacion)
SELECT 202612, ID, ID, DOCUMENTO, CONCAT('OP', LPAD(ID, 8, '0'))
FROM asignaciones WHERE PERIODO = 202612;

INSERT INTO asignaciones_cuentas_apertura (periodo, reporte_id, cuenta_id, numdoc, operacion)
SELECT 202612, ID, 300000 + ID, DOCUMENTO, CONCAT('OPB', LPAD(ID, 8, '0'))
FROM asignaciones WHERE PERIODO = 202612 AND ID <= 12101;

ANALYZE TABLE asignaciones, asignaciones_cosechas_fechas, asignaciones_gestiones_mensuales, asignaciones_pagos_resumen_pq, asignaciones_cuentas_apertura;

CREATE OR REPLACE SQL SECURITY INVOKER VIEW vw_asignaciones_powerquery AS
SELECT
    a.PERIODO, a.ID, a.CADENA, cf.FECHA_COMPRA, a.DOCUMENTO AS NRO_DOC_TIT, a.TITULAR,
    COALESCE(a.FLG_CLIENTES, 1) AS `SIG_CLIT.`, COALESCE(a.FLG_CUENTAS, 1) AS `CANT._CTAS.`,
    a.TIPO_MONTO, a.ANIO_CASTIGO AS `AÃ‘O_CAST.`, a.DEPARTAMENTO AS `DPTO.`, a.ZONA, a.R_KAPITAL,
    a.EDAD, a.SEXO, a.ESTADO_CIVIL AS `ESTADO CIVIL`,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS SEGMENTO,
    CAST(NULL AS CHAR(100) CHARSET utf8mb4) AS SUBSEGMENTO,
    COALESCE(NULLIF(TRIM(a.MC), ''), 'SG') AS MC,
    COALESCE(NULLIF(TRIM(a.SITUACION), ''), 'SIN GESTION') AS SITUACION,
    COALESCE(NULLIF(TRIM(gm.MEJOR_REACCION), ''), 'SIN GESTION') AS `MEJOR REACCION`,
    COALESCE(NULLIF(TRIM(gm.ULTIMA_GESTION), ''), 'SIN GESTION') AS `ULTIMA GESTION`,
    COALESCE(NULLIF(TRIM(gm.MEJOR_GESTION_MES_ANT), ''), 'SIN GESTION') AS MEJOR_GESTION_MES_ANT,
    a.CEL1, a.CEL2, a.CEL3, a.ORIGEN, a.ENTIDAD, a.COSECHA, a.CANAL, a.T_CANAL,
    a.GESTOR_ASIGNADO, COALESCE(NULLIF(TRIM(a.NUEVO_GESTOR), ''), a.GESTOR_ASIGNADO) AS NUEVO_GESTOR,
    COALESCE(a.META, 0.00) AS META, COALESCE(a.DEUDA_CAPITAL, 0.00) AS CAPITAL,
    COALESCE(a.INTERES, 0.00) AS INTERES, COALESCE(a.DEUDA_TOTAL, 0.00) AS DEUDA_TOTAL,
    COALESCE(pq.ACUM_ANIOS_COMPLETOS, 0.00) AS ACUM_ANIOS_COMPLETOS,
    COALESCE(pq.ACUM_PARCIAL_VENTANA, 0.00) AS ACUM_PARCIAL_VENTANA,
    COALESCE(pq.PAG_M6, 0.00) AS PAG_M6, COALESCE(pq.PAG_M5, 0.00) AS PAG_M5,
    COALESCE(pq.PAG_M4, 0.00) AS PAG_M4, COALESCE(pq.PAG_M3, 0.00) AS PAG_M3,
    COALESCE(pq.PAG_M2, 0.00) AS PAG_M2, COALESCE(pq.PAG_M1, 0.00) AS PAG_M1,
    COALESCE(pq.ACUM_PAGO, a.ACUM_PAGO, 0.00) AS ACUM_PAGO,
    COALESCE(NULLIF(TRIM(a.ESTADO_PAGO), ''), 'SINPAGOS') AS ESTADO_PAGO
FROM asignaciones a
LEFT JOIN asignaciones_cosechas_fechas cf
    ON cf.ENTIDAD = COALESCE(a.ENTIDAD, '') AND cf.COSECHA = COALESCE(a.COSECHA, '')
LEFT JOIN asignaciones_gestiones_mensuales gm
    ON gm.PERIODO = a.PERIODO AND gm.REPORTE_ID = a.ID
LEFT JOIN asignaciones_pagos_resumen_pq pq
    ON pq.PERIODO = a.PERIODO AND pq.REPORTE_ID = a.ID;
SQL

echo "[PQ-BENCH] Ejecutando EXPLAIN y EXPLAIN ANALYZE..."
"${MYSQL_CMD[@]}" kp_pq_bench_ci -e "EXPLAIN SELECT * FROM vw_asignaciones_powerquery WHERE PERIODO = 202612;" | tee "$OUT_DIR/explain.txt"
"${MYSQL_CMD[@]}" kp_pq_bench_ci -e "EXPLAIN ANALYZE SELECT * FROM vw_asignaciones_powerquery WHERE PERIODO = 202612;" | tee "$OUT_DIR/explain_analyze.txt"

# 1. Escritura incremental de 500 actualizaciones (simulando lote CDC/reportes) en reposo
t0=$(date +%s%3N)
"${MYSQL_CMD[@]}" kp_pq_bench_ci -e "START TRANSACTION; UPDATE asignaciones SET NUEVO_GESTOR = 'David Reyes' WHERE PERIODO = 202612 AND ID BETWEEN 1 AND 500; COMMIT;"
t1=$(date +%s%3N)
WRITE_IDLE_MS=$((t1 - t0))

# 2. Lectura completa simple (238,712 filas)
t0=$(date +%s%3N)
"${MYSQL_CMD[@]}" -N -B -q kp_pq_bench_ci -e "SELECT * FROM vw_asignaciones_powerquery WHERE PERIODO = 202612" > /dev/null
t1=$(date +%s%3N)
READ_SINGLE_MS=$((t1 - t0))

# 3. Concurrencia real: 2 lecturas completas simultÃ¡neas de Power Query + 500 escrituras concurrentes
t0=$(date +%s%3N)
"${MYSQL_CMD[@]}" -N -B -q kp_pq_bench_ci -e "SELECT * FROM vw_asignaciones_powerquery WHERE PERIODO = 202612" > /dev/null &
PID1=$!
"${MYSQL_CMD[@]}" -N -B -q kp_pq_bench_ci -e "SELECT * FROM vw_asignaciones_powerquery WHERE PERIODO = 202612" > /dev/null &
PID2=$!
tw0=$(date +%s%3N)
"${MYSQL_CMD[@]}" kp_pq_bench_ci -e "START TRANSACTION; UPDATE asignaciones SET NUEVO_GESTOR = 'Laura Salazar' WHERE PERIODO = 202612 AND ID BETWEEN 501 AND 1000; COMMIT;"
tw1=$(date +%s%3N)
WRITE_CONCURRENT_MS=$((tw1 - tw0))
wait "$PID1" "$PID2"
t1=$(date +%s%3N)
CONCURRENT_TOTAL_MS=$((t1 - t0))

"${MYSQL_CMD[@]}" -e "DROP DATABASE IF EXISTS kp_pq_bench_ci;"

cat <<EOF | tee "$OUT_DIR/summary.txt"
=== BENCHMARK POWER QUERY + CONCURRENCIA (238,712 filas / 250,813 cuentas) ===
WRITE_500_IDLE_MS=${WRITE_IDLE_MS}
WRITE_500_DURING_2X_PQ_READ_MS=${WRITE_CONCURRENT_MS}
READ_SINGLE_238712_MS=${READ_SINGLE_MS}
CONCURRENT_2X_READ_PLUS_WRITE_MS=${CONCURRENT_TOTAL_MS}
EOF
