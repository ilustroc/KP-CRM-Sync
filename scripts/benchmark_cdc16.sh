#!/usr/bin/env bash
set -euo pipefail

# Ejecuta la matriz completa de benchmarks CDC-16 v3 (100, 500, 1000, 10000)
# en procesos --release aislados sobre MariaDB y MySQL Docker locales.

export KP_BENCH_DISPOSABLE_DOCKER=1
export KP_SYNC_EXECUTE_REPORTS=false

BIN=$(cargo test --release --test cdc16_benchmark --no-run --message-format=json \
  | grep -o '"executable":"[^"]*cdc16_benchmark[^"]*"' \
  | head -n1 \
  | sed 's/"executable":"\(.*\)"/\1/')

if [ -z "${BIN:-}" ] || [ ! -x "$BIN" ]; then
  echo "No se pudo localizar el binario release de cdc16_benchmark" >&2
  exit 1
fi

OUT_DIR="${OUT_DIR:-target/cdc16-results}"
mkdir -p "$OUT_DIR"
: > "$OUT_DIR/benchmarks.jsonl"

for workload in asignar_insert asignar_update ccd_graph delete_multi_fk; do
  for size in 100 500 1000 10000; do
    echo ">>> Running CDC-16 bench: workload=${workload} size=${size}"
    KP_BENCH_WORKLOAD="$workload" KP_BENCH_SIZE="$size" \
      "$BIN" --ignored --nocapture --exact isolated_cdc16_benchmark \
      | tee /dev/stderr \
      | grep "CDC16_BENCH_JSON" \
      | sed 's/^CDC16_BENCH_JSON //' >> "$OUT_DIR/benchmarks.jsonl"
  done
done
