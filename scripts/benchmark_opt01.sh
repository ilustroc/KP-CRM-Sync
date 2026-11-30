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
for variant in baseline optimized; do
  export KP_BENCH_VARIANT="$variant"
  # Cargo fingerprints for copied source trees can collide when a target dir
  # is shared. Each variant must compile its own executable and dependencies.
  export CARGO_TARGET_DIR="$PWD/target/opt01-build-$variant"
  manifest="$PWD/Cargo.toml"
  if [[ "$variant" == baseline ]]; then manifest="$baseline_dir/Cargo.toml"; fi
  for latency in 0 20; do
    export KP_BENCH_LATENCY_MS="$latency"
    if [[ "$latency" == 20 ]]; then
      curl -fsS -X POST http://127.0.0.1:8474/proxies/mariadb/toxics -H 'Content-Type: application/json' \
        -d '{"name":"wan","type":"latency","stream":"downstream","toxicity":1.0,"attributes":{"latency":20,"jitter":0}}'
    fi
    for workload in insert_clientes_cuentas update_asignar_clientes; do
      export KP_BENCH_WORKLOAD="$workload"
      sizes='100 500 1000 10000'
      if [[ "$workload" == update_asignar_clientes ]]; then sizes='100 500'; fi
      for size in $sizes; do
        export KP_BENCH_SIZE="$size"
        cargo test --release --manifest-path "$manifest" --test opt_benchmark -- \
          --ignored --exact isolated_incremental_benchmark --nocapture \
          | tee "target/opt01-results/${variant}-${workload}-${latency}ms-${size}.log"
      done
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
assert len(data)==24,len(data)
for row in data:
    assert (row['stages'] is not None)==(row['variant']=='optimized'),row
with open('target/opt01-results/results.json','w') as f:
    json.dump(data,f,indent=2)
for row in data:
    print(row['variant'],row['workload'],row['latency_ms'],row['changes'],round(row['elapsed_us']/1e6,3),row['peak_process_rss'])
lines=['# RUST-OPT-01 measured comparison','',
       'Release, batch 500, one sample per cell. Not a VPS SLA.', '',
       '| Workload | TCP delay | Changes | Baseline seconds | Optimized seconds | Ratio |',
       '| --- | --- | ---: | ---: | ---: | ---: |']
for workload,sizes in [('insert_clientes_cuentas',[100,500,1000,10000]),('update_asignar_clientes',[100,500])]:
    for latency in ['0','20']:
        for size in sizes:
            pair={r['variant']:r for r in data if r['latency_ms']==latency and r['changes']==size and r['workload']==workload}
            old=pair['baseline']['elapsed_us']/1e6
            new=pair['optimized']['elapsed_us']/1e6
            lines.append(f'| {workload} | {latency} ms | {size} | {old:.3f} | {new:.3f} | {old/new:.2f}x |')
report='\n'.join(lines)+'\n'
with open('target/opt01-results/comparison.md','w') as f:
    f.write(report)
import os
if os.environ.get('GITHUB_STEP_SUMMARY'):
    with open(os.environ['GITHUB_STEP_SUMMARY'],'a') as f:
        f.write(report)
PY
