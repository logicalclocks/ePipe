#!/bin/bash
# Runs one bench.py experiment per ePipe configuration, each on a freshly deployed epipe-bench,
# and appends the results, with the resources used over the experiment, to OUT.
# Each line of CONFIGS is "<label>|<deploy_bench.py args>|<bench.py args>".
# Usage: sweep.sh <configs file> <output jsonl> <samples jsonl>
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
CONFIGS=$1
OUT=$2
SAMPLES=$3
NS=hopsworks
DRIVER=${DRIVER:-epipe-bench-py}

while IFS='|' read -r label deploy_args bench_args; do
  [[ -z "$label" || "$label" == \#* ]] && continue
  echo "== $label" >&2
  # shellcheck disable=SC2086
  deployed=$(python3 -I "$HERE/deploy_bench.py" $deploy_args)
  metrics=$(python3 -I -c 'import json,sys; print(json.loads(sys.argv[1])["metrics_url"])' "$deployed")
  sleep 15
  # shellcheck disable=SC2086
  result=$(kubectl -n $NS exec "$DRIVER" -- python3 -I /root/bench.py $bench_args --metrics-url "$metrics" \
    --label "$label" --timeline "/root/tl-$label.jsonl")
  echo "$result" | while read -r line; do
    window=$(python3 -I -c 'import json,sys; r=json.loads(sys.argv[1]); print(r["start"], r["end"])' "$line")
    # shellcheck disable=SC2086
    res=$(python3 -I "$HERE/resources.py" "$SAMPLES" $window)
    python3 -I -c 'import json,sys; r=json.loads(sys.argv[1]); r["deploy"]=json.loads(sys.argv[2]); r["resources"]=json.loads(sys.argv[3]); print(json.dumps(r))' \
      "$line" "$deployed" "$res" | tee -a "$OUT"
  done
done < "$CONFIGS"
