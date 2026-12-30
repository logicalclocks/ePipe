#!/bin/bash
# End-to-end test of several ePipe instances that share the work through the lease, against a throwaway single-node
# RonDB cluster while files change all the time. See README.md for the inputs. With 1 or 2 as its argument it runs that
# half of the scenarios.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${PORT:-42186}
PART=${1:-all}
# RonDB's default. RonDB drops a client it has not heard from for four times this long, and with it the client's locks.
API_HEARTBEAT=1500
source "$HERE/cluster.sh"
FAILED=0
declare -A PIDS=()
STUB_PID=""
WRITER_PID=""

cleanup() {
  [ -n "$WRITER_PID" ] && kill "$WRITER_PID" 2>/dev/null || true
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
  [ -n "$STUB_PID" ] && kill "$STUB_PID" 2>/dev/null || true
  [ -f "$WORK/mysqld/mysqld.pid" ] && kill -CONT "$(cat "$WORK/mysqld/mysqld.pid")" 2>/dev/null || true
  stop_cluster
}
trap cleanup EXIT

pass() { echo "PASS $1"; }
fail() { echo "FAIL $1"; FAILED=1; }
check() { local what=$1; shift; if "$@"; then pass "$what"; else fail "$what"; fi; }
# Not the time of day, which can be set while the test runs.
now_ms() { local up; read -r up _ < /proc/uptime; echo "${up/./}0"; }

metrics_port() { echo $((PORT + 4 + $(printf '%d' "'$1") - $(printf '%d' "'a"))); }

# An instance reports its name to the stub as its OpenSearch user.
start() {
  local name=$1
  mkdir -p "$WORK/logs/$name"
  cat > "$WORK/$name.ini" <<EOF
connection = $CS
database = hops
meta_database = hopsworks
poll_maxTimeToWait = 100
log_level = 1
log_dir = $WORK/logs/$name
elastic_addr = 127.0.0.1:$STUB_PORT
username = $name
password = x
instance = $name
hopsworks = true
fs_mutations_tu = 50
fs_mutations_tu = 20
fs_mutations_tu = 2
ewait_time = 50
stats = true
metricsServer = 127.0.0.1:$(metrics_port "$name")
EOF
  LD_LIBRARY_PATH="$RONDB_DIR/lib" "$EPIPE" -c "$WORK/$name.ini" >> "$WORK/logs/$name.out" 2>&1 &
  PIDS[$name]=$!
}

signal() { kill -"$2" "${PIDS[$1]}"; }
# Waits for an instance that was told to stop, and gives its exit code.
gone() {
  local rc=0
  wait "${PIDS[$1]}" 2>/dev/null || rc=$?
  unset "PIDS[$1]"
  echo "$rc" > "$WORK/exit-$1"
}

metric() { curl -s -m 1 "http://127.0.0.1:$(metrics_port "$1")/metrics" 2>/dev/null | sed -n "s/^$2{service=\"search\"} //p"; }
active() { [ "$(metric "$1" epipe_active)" = 1 ]; }
candidate_ready() { [ "$(metric "$1" epipe_candidate_ready)" = 1 ]; }
holder() { sql -N hopsworks -e "select ifnull(holder, '') from epipe_lease where service = 'search'" 2>/dev/null; }

# Passes when the command succeeds within the time, and says how long it took.
within() {
  local ms=$1 what=$2 from; shift 2
  from=$(now_ms)
  while ! "$@"; do
    if [ $(($(now_ms) - from)) -gt "$ms" ]; then fail "$what: not within $ms ms"; return 0; fi
    sleep 0.1
  done
  pass "$what, after $(($(now_ms) - from)) ms"
}

# Changes one of 100 files every few ms, each change with its log row in one transaction.
write_changes() {
  local n=1000
  while :; do
    n=$((n + 1))
    echo "START TRANSACTION; UPDATE hdfs_inodes SET size = $n, logical_time = $n WHERE id = $((2000 + n % 100));"
    echo "INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, $((2000 + n % 100)), $n, 4, 4, 'w$((n % 100)).csv', 2, 4, 4, 'w$((n % 100)).csv'); COMMIT; DO SLEEP(0.004);"
  done
}
start_writer() {
  # Not through sql: it would run as a child of the process that stop_writer ends.
  write_changes 2>/dev/null | "$RONDB_DIR/bin/mysql" -uroot -h127.0.0.1 -P"$MYSQL_PORT" --force hops \
    > /dev/null 2> "$WORK/logs/writer.err" &
  WRITER_PID=$!
}
stop_writer() {
  kill "$WRITER_PID" 2>/dev/null || true
  wait "$WRITER_PID" 2>/dev/null || true
  WRITER_PID=""
}
log_rows() { sql -N -e "select count(*) from hops.hdfs_metadata_log" 2>/dev/null; }
# Whether the instance has sent a change of held-dir.csv, whose requests the stub can hold.
held_by() { grep 'held-dir.csv' "$WORK/bulk.jsonl" | grep -q "$(printf '%s:x' "$1" | base64)"; }
log_empty() { [ "$(log_rows)" = 0 ]; }

# Stops the writer, waits until the log is empty, and compares the last document of each file with RonDB and the
# instances that sent requests, in order, with those expected.
settle() {
  local expected=$1
  stop_writer
  within 20000 "every change consumed" log_empty
  sleep 0.5
  sql -N hops -e "select id, size from hdfs_inodes where parent_id = 4 and name like 'w%'" > "$WORK/files.tsv"
  python3 -I "$HERE/lease_check.py" "$WORK/bulk.jsonl" "$WORK/files.tsv" "$expected" || FAILED=1
}
scenario() {
  echo "== Scenario $1"
  : > "$WORK/bulk.jsonl"
  start_writer
}

start_cluster
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled)
WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 99)
SELECT 4, 4, CONCAT('w', i, '.csv'), 2000 + i, 2, 2, 0, 0, 0, 0, 1, 0 FROM n;
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled)
VALUES (4, 4, 'held-dir.csv', 3000, 2, 2, 5, 0, 0, 0, 1, 0);"
python3 -I "$HERE/bulk_stub.py" "$STUB_PORT" "$WORK/bulk.jsonl" "$WORK/index.jsonl" 2>"$WORK/logs/stub.err" &
STUB_PID=$!

if [ "$PART" != 2 ]; then
scenario "one: a single instance, stopped, replaced and killed"
start a
within 8000 "the only instance is active" active a
sleep 1
signal a TERM; gone a
check "it gave the lease back" [ "$(holder)" = "" ]
check "it exited with 0" [ "$(cat "$WORK/exit-a")" = 0 ]
start b
within 5000 "a new pod is active at once" active b
sleep 1
signal b KILL; gone b
start b
within 5000 "a process killed in its pod is active again at once" active b
sleep 1
settle "a b"

scenario "two: a second instance joins, and the first is stopped"
start a
within 10000 "the second instance is a candidate" candidate_ready b
check "only one is active" [ "$(metric a epipe_active)$(metric b epipe_active)" = 01 ]
sleep 1
signal b TERM
within 8000 "the candidate is active" active a
gone b
check "the lease went straight to it" grep -q "Hands search over to a" -r "$WORK/logs/b"
settle "b a"

scenario "killed: the active instance is gone for good"
start b
within 10000 "a candidate is ready" candidate_ready a
signal a KILL; gone a
within 15000 "the other took over" active b
settle "a b"

scenario "restart: a process that is back before its time is over keeps the lease"
start a
within 10000 "a candidate is ready" candidate_ready b
signal b KILL; gone b
sleep 9
start b
within 5000 "it is active again" active b
sleep 5
check "the standby took nothing" [ "$(metric a epipe_active)" = 0 ]
settle "b"

scenario "frozen: an instance wakes up after another has taken over, with an answer from OpenSearch"
within 10000 "a candidate is ready" candidate_ready b
touch "$WORK/hold"
sql hops -e "INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 3000, 2, 4, 4, 'held-dir.csv', 2, 4, 4, 'held-dir.csv');"
held_rows() { [ "$(sql -N hops -e 'select count(*) from hdfs_metadata_log where inode_id = 3000')" = 1 ]; }
within 5000 "its request waits for an answer" held_by b
signal b STOP
within 18000 "the other took over" active a
within 5000 "the successor sends the same change" held_by a
echo a > "$WORK/hold"
sleep 1
signal b CONT
gone b
check "it found that it lost the lease and exited" [ "$(cat "$WORK/exit-b")" = 1 ]
check "its log says so" grep -q "lost the lease of search" -r "$WORK/logs/b"
check "it deleted no log row" held_rows
rm "$WORK/hold"
settle "b a"
signal a KILL; gone a
fi

if [ "$PART" != 1 ]; then
scenario "locked: a frozen client of RonDB holds a lock on the lease when its holder is killed"
start a
within 15000 "an instance is active" active a
start b
within 10000 "a candidate is ready" candidate_ready a
stop_writer
within 10000 "every change consumed" log_empty
sql hopsworks -e "start transaction; select * from epipe_lease where service = 'search' for share; do sleep(100)" >/dev/null 2>&1 &
LOCKER=$!
sleep 1
kill -STOP "$(cat "$WORK/mysqld/mysqld.pid")"
signal a KILL; gone a
within 15000 "the other took over" active b
kill -CONT "$(cat "$WORK/mysqld/mysqld.pid")"
kill "$LOCKER" 2>/dev/null || true

echo "== Scenario rebuild: the active instance is killed while it rebuilds the index"
for _ in $(seq 1 60); do log_empty && break; sleep 1; done
signal b TERM; gone b
python3 -I -c 'import sys, urllib.request
urllib.request.urlopen(urllib.request.Request(sys.argv[1], method="DELETE"))' "http://127.0.0.1:$STUB_PORT/projects"
: > "$WORK/bulk.jsonl"
touch "$WORK/hold"
start a
within 10000 "it rebuilds the index" held_by a
start b
sleep 5
echo a > "$WORK/hold"
signal a KILL; gone a
within 18000 "the other took over" active b
marked() {
  curl -s "http://127.0.0.1:$STUB_PORT/projects" | python3 -I -c 'import json, sys
index = json.load(sys.stdin)["projects"]
epipe = index["mappings"].get("_meta", {}).get("epipe", {})
sys.exit(not (epipe.get("documents") and epipe.get("index_uuid") == index["settings"]["index"]["uuid"]))'
}
within 15000 "the index is marked as complete" marked
rm "$WORK/hold"
start_writer
sleep 1
settle "a b"

scenario "rondb: all data nodes fail with two instances running"
start a
within 10000 "a candidate is ready" candidate_ready b
pkill -9 -f "ndbmtd --ndb-connectstring=$CS" || true
sleep 9
check "no instance is active" [ "$(metric a epipe_active)$(metric b epipe_active)" = 00 ]
"$RONDB_DIR/bin/ndbmtd" --ndb-connectstring="$CS" --ndb-nodeid=1 >/dev/null
"$RONDB_DIR/bin/ndb_waiter" -c "$CS" --timeout=300 >/dev/null
one_active() { [ "$(($(metric a epipe_active || echo 0) + $(metric b epipe_active || echo 0)))" = 1 ]; }
within 40000 "one instance is active again" one_active
sleep 3
check "still only one is active" one_active
settle "b*"
fi

[ "$FAILED" = 0 ] && echo "== ALL PASSED" || echo "== FAILURES, logs in $WORK/logs"
exit $FAILED
