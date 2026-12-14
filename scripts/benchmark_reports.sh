#!/usr/bin/env bash
set -euo pipefail

# Ejecuta benchmarks de actualización incremental de NUEVO_GESTOR (1, 10, 100, 500, 1000 clientes)
# sobre una cartera sintética de 10,000 clientes en laboratorio Docker.

export KP_BENCH_DISPOSABLE_DOCKER=1
export KP_SYNC_EXECUTE_REPORTS=true

BIN=$(cargo test --release --test reports_benchmark --no-run --message-format=json \
  | grep -o '"executable":"[^"]*reports_benchmark[^"]*"' \
  | head -n1 \
  | sed 's/"executable":"\(.*\)"/\1/')

if [ -z "${BIN:-}" ] || [ ! -x "$BIN" ]; then
  echo "No se pudo localizar el binario release de reports_benchmark" >&2
  exit 1
fi

OUT_DIR="${OUT_DIR:-target/reports-results}"
mkdir -p "$OUT_DIR"
: > "$OUT_DIR/benchmarks.jsonl"

for k in 1 10 100 500 1000; do
  echo ">>> Running incremental report bench: affected_clients=${k}"
  KP_REPORT_BENCH_CLIENTS="$k" \
    "$BIN" --ignored --nocapture --exact isolated_reports_incremental_benchmark \
    | tee /dev/stderr \
    | grep "REPORT_BENCH_JSON" \
    | sed 's/^REPORT_BENCH_JSON //' >> "$OUT_DIR/benchmarks.jsonl"
done
