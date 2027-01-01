#!/bin/bash
# Samples the cgroup CPU and memory counters of ePipe, the RonDB data node, mysqld and OpenSearch
# every INTERVAL seconds as JSON lines, until killed. KUBECONFIG selects the cluster.
# Usage: sample.sh <output file> [interval seconds]
set -u
OUT=$1
INTERVAL=${2:-5}
NS=hopsworks
read_cgroup() {
  kubectl -n $NS exec "$@" -- sh -c 'echo $(grep -E "^(usage_usec|throttled_usec)" /sys/fs/cgroup/cpu.stat | cut -d" " -f2) $(cat /sys/fs/cgroup/memory.current)' 2>/dev/null
}
while true; do
  now=$(date +%s.%N)
  epipe=$(kubectl -n $NS get pods -l app=epipe-bench --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
  line="{\"epoch\":$now"
  for target in "epipe:$epipe:epipe" "ndbmtd:node-group-0-0:ndbmtd" "mysqld:mysqlds-0:mysqld" "opensearch:opensearch-0:opensearch"; do
    IFS=: read -r name pod container <<< "$target"
    [ -n "$pod" ] || continue
    set -- $(read_cgroup "$pod" -c "$container")
    [ $# -eq 3 ] && line="$line,\"$name\":{\"pod\":\"$pod\",\"cpu_usec\":$1,\"throttled_usec\":$2,\"mem\":$3}"
  done
  echo "$line}" >> "$OUT"
  sleep "$INTERVAL"
done
