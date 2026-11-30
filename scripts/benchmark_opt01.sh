#!/usr/bin/env bash
set -euo pipefail
# CI/local Docker only. The caller initializes isolated schemas and v1/v2 procedures.
export KP_BENCH_DISPOSABLE_DOCKER=1
export KP_SYNC_SOURCE_URL='mysql://kp_lab:lab_fixture_only@127.0.0.1:33306/u480021566_prueba'
export KP_SYNC_TARGET_URL='mysql://kp_sync_pilot:pilot_secret_pass@127.0.0.1:23306/kp_crm_replica_v3_test'
export KP_SYNC_EXECUTE_REPORTS=false
export KP_SYNC_TARGET_SCHEMA=kp_crm_replica_v3_test
export KP_SYNC_CONTROL_DB=kp_control_v3_test
export KP_SYNC_ENVIRONMENT=local
export KP_SYNC_PERIODO_ACTIVO=202611
export KP_SYNC_ENABLED_PERIODS=202611

mkdir -p target/opt01-results
docker run -d --name kp-opt01-proxy --network host ghcr.io/shopify/toxiproxy:2.12.0
trap 'docker rm -f kp-opt01-proxy >/dev/null' EXIT
for _ in {1..30}; do
  if curl -fsS http://127.0.0.1:8474/version; then break; fi
  sleep 1
done
curl -fsS -X POST http://127.0.0.1:8474/proxies -H 'Content-Type: application/json' \
  -d '{"name":"mariadb","listen":"127.0.0.1:33306","upstream":"127.0.0.1:13306"}'

baseline_dir="$(mktemp -d)"
git archive 2f0876a3d1c994d95d4394ca27529eae4ff6bf92 | tar -x -C "$baseline_dir"
cp tests/opt_benchmark.rs "$baseline_dir/tests/opt_benchmark.rs"
export CARGO_TARGET_DIR="$PWD/target/opt01-build"
for variant in baseline optimized; do
  export KP_BENCH_VARIANT="$variant"
  manifest="$PWD/Cargo.toml"
  if [[ "$variant" == baseline ]]; then manifest="$baseline_dir/Cargo.toml"; fi
  for latency in 0 20; do
    export KP_BENCH_LATENCY_MS="$latency"
    if [[ "$latency" == 20 ]]; then
      curl -fsS -X POST http://127.0.0.1:8474/proxies/mariadb/toxics -H 'Content-Type: application/json' \
        -d '{"name":"wan","type":"latency","stream":"downstream","toxicity":1.0,"attributes":{"latency":20,"jitter":0}}'
    fi
    for size in 100 500 1000 10000; do
      export KP_BENCH_SIZE="$size"
      cargo test --release --manifest-path "$manifest" --test opt_benchmark -- \
        --ignored --exact isolated_incremental_benchmark --nocapture \
        | tee "target/opt01-results/${variant}-${latency}ms-${size}.log"
    done
    if [[ "$latency" == 20 ]]; then
      curl -fsS -X DELETE http://127.0.0.1:8474/proxies/mariadb/toxics/wan
    fi
  done
done
python3 - <<'PY'
import glob,json
data=[]
for path in sorted(glob.glob('target/opt01-results/*.log')):
    for line in open(path):
        if 'BENCH_JSON ' in line:
            data.append(json.loads(line.split('BENCH_JSON ',1)[1]))
assert len(data)==16,len(data)
with open('target/opt01-results/results.json','w') as f:
    json.dump(data,f,indent=2)
for row in data:
    print(row['variant'],row['latency_ms'],row['changes'],round(row['elapsed_us']/1e6,3),row['peak_process_rss'])
PY
