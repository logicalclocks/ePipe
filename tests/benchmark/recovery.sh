#!/bin/bash
# Times ePipe's startup recovery of a backlog: stops epipe-bench, writes ROWS hdfs_metadata_log rows
# while it is down, starts it, and reports how long the backlog took to drain and the pod's memory
# peak. KUBECONFIG selects the cluster.
# Usage: recovery.sh <rows> <dataset inode> <dir inode>
set -euo pipefail
ROWS=$1
DATASET=$2
DIR=$3
NS=hopsworks
DRIVER=${DRIVER:-epipe-bench-py}

pending() {
  kubectl -n $NS exec "$DRIVER" -- python3 -I -c "
import pymysql
c = pymysql.connect(read_default_file='/root/my.cnf', autocommit=True)
cur = c.cursor()
cur.execute('SELECT COUNT(*) FROM hops.hdfs_metadata_log')
print(cur.fetchone()[0])"
}

kubectl -n $NS scale deploy/epipe-bench --replicas=0 >/dev/null
kubectl -n $NS wait --for=delete pod -l app=epipe-bench --timeout=120s >/dev/null
kubectl -n $NS exec "$DRIVER" -- python3 -I /root/bench.py burst --dataset "$DATASET" --dir-inode "$DIR" \
  --burst "$ROWS" --chunk 2000 --drain-timeout 0 --label "recovery-$ROWS" >/dev/null
before=$(pending)
kubectl -n $NS scale deploy/epipe-bench --replicas=1 >/dev/null
start=$(date +%s.%N)
kubectl -n $NS wait --for=condition=Ready pod -l app=epipe-bench --timeout=120s >/dev/null
pod=$(kubectl -n $NS get pods -l app=epipe-bench -o jsonpath='{.items[0].metadata.name}')
left=$before
while [ "$left" -gt 0 ]; do
  sleep 1
  left=$(pending)
  if [ "$(echo "$(date +%s.%N) - $start > 1800" | bc)" = 1 ]; then
    break
  fi
done
end=$(date +%s.%N)
peak=$(kubectl -n $NS exec "$pod" -c epipe -- cat /sys/fs/cgroup/memory.peak)
restarts=$(kubectl -n $NS get pod "$pod" -o jsonpath='{.status.containerStatuses[?(@.name=="epipe")].restartCount}')
python3 -I -c 'import json,sys
rows, left, start, end, peak, restarts = int(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
print(json.dumps({"mode": "recovery", "rows": rows, "left": left, "seconds": round(end - start, 1),
                  "per_s": round((rows - left) / (end - start), 1), "mem_peak_mib": peak // 2**20, "restarts": restarts}))' \
  "$before" "$left" "$start" "$end" "$peak" "$restarts"
