#!/bin/bash
# End-to-end test of ePipe against a throwaway single-node RonDB cluster.
# See README.md for the inputs.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
: "${RONDB_DIR:?set RONDB_DIR to an extracted RonDB release tarball}"
: "${HOPS_SCHEMA_DIR:?set HOPS_SCHEMA_DIR to the schema/ directory of hops-metadata-dal-impl-ndb-enterprise}"
: "${HOPSWORKS_DDL:?set HOPSWORKS_DDL to V4.0.0__initial_tables.sql from hopsworks-ee}"
HIVE4_SCHEMA=${HIVE4_SCHEMA:-}
HIVE3_SCHEMA=${HIVE3_SCHEMA:-}
EPIPE=${EPIPE:-$HERE/../../build/ePipe}
WORK=${WORK:-$HERE/work}
PORT=${PORT:-41186}
MGM_PORT=$PORT
NDBD_PORT=$((PORT + 1))
MYSQL_PORT=$((PORT + 2))
STUB_PORT=$((PORT + 3))
CS=127.0.0.1:$MGM_PORT

rm -rf "$WORK"
mkdir -p "$WORK"/{mgmd,ndbd,mysqld,logs}
FAILED=0
EPIPE_PID=""
STUB_PID=""

sql() { "$RONDB_DIR/bin/mysql" -uroot -h127.0.0.1 -P"$MYSQL_PORT" "$@"; }

cleanup() {
  [ -n "$EPIPE_PID" ] && kill "$EPIPE_PID" 2>/dev/null || true
  [ -n "$STUB_PID" ] && kill "$STUB_PID" 2>/dev/null || true
  [ -f "$WORK/mysqld/mysqld.pid" ] && kill "$(cat "$WORK/mysqld/mysqld.pid")" 2>/dev/null || true
  sleep 3
  "$RONDB_DIR/bin/ndb_mgm" -c "$CS" -e shutdown >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Polls until the query returns the expected value; fails after 60 s.
wait_for() {
  local query=$1 expected=$2 what=$3
  for _ in $(seq 1 60); do
    [ "$(sql -N -e "$query" 2>/dev/null)" = "$expected" ] && { echo "PASS $what"; return 0; }
    sleep 1
  done
  echo "FAIL $what: '$(sql -N -e "$query")' != '$expected'"
  FAILED=1
}

start_epipe() {
  local name=$1; shift
  {
    echo "connection = $CS"
    echo "database = hops"
    echo "meta_database = hopsworks"
    echo "poll_maxTimeToWait = 1000"
    echo "recovery = true"
    echo "log_level = 1"
    printf '%s\n' "$@" | grep -q '^log_dir' || echo "log_dir = $WORK/logs/$name"
    printf '%s\n' "$@" | grep -q '^elastic_addr' || echo "elastic_addr = 127.0.0.1:$STUB_PORT"
    echo "ewait_time = 500"
    echo "stats = false"
    printf '%s\n' "$@"
  } > "$WORK/$name.ini"
  mkdir -p "$WORK/logs/$name"
  : > "$WORK/bulk.jsonl"
  LD_LIBRARY_PATH="$RONDB_DIR/lib" "$EPIPE" -c "$WORK/$name.ini" > "$WORK/logs/$name.out" 2>&1 &
  EPIPE_PID=$!
  sleep 5
  kill -0 "$EPIPE_PID" || { echo "FAIL $name: ePipe exited at startup"; tail -20 "$WORK/logs/$name.out"; exit 1; }
}

# Passes when the scenario's log has the line.
expect_log() {
  local name=$1 line=$2 what=$3
  if grep -qF "$line" "$WORK/logs/$name.out" "$WORK"/logs/"$name"/*.log 2>/dev/null; then
    echo "PASS $what"
  else
    echo "FAIL $what: no '$line' in the log"; FAILED=1
  fi
}

# Retries a statement while RonDB comes back.
sql_retry() {
  for _ in $(seq 1 60); do sql "$@" 2>/dev/null && return 0; sleep 2; done
  sql "$@"
}

stop_epipe() {
  kill -0 "$EPIPE_PID" 2>/dev/null || { echo "FAIL ePipe died"; FAILED=1; }
  kill "$EPIPE_PID" 2>/dev/null || true
  wait "$EPIPE_PID" 2>/dev/null || true
  EPIPE_PID=""
}

echo "== Starting RonDB $("$RONDB_DIR/bin/ndb_mgmd" --version | head -1)"
cat > "$WORK/config.ini" <<EOF
[ndbd default]
NoOfReplicas=1
AutomaticMemoryConfig=0
DataMemory=700M
DiskPageBufferMemory=64M
SharedGlobalMemory=300M
TransactionMemory=200M
RedoBuffer=32M
MaxNoOfTables=2048
MaxNoOfAttributes=40000
MaxNoOfOrderedIndexes=2048
MaxNoOfUniqueHashIndexes=1024
MaxNoOfTriggers=8000
NumCPUs=4
ServerPort=$NDBD_PORT
# Tolerate a loaded build machine instead of shutting the node down.
TimeBetweenWatchDogCheck=30000
HeartbeatIntervalDbApi=5000
[ndb_mgmd]
NodeId=65
HostName=127.0.0.1
PortNumber=$MGM_PORT
DataDir=$WORK/mgmd
[ndbd]
NodeId=1
HostName=127.0.0.1
DataDir=$WORK/ndbd
[mysqld]
NodeId=67
HostName=127.0.0.1
[api]
[api]
EOF
cat > "$WORK/my.cnf" <<EOF
[mysqld]
ndbcluster
ndb-connectstring=$CS
port=$MYSQL_PORT
bind-address=127.0.0.1
socket=$WORK/mysqld/mysql.sock
datadir=$WORK/mysqld/data
basedir=$RONDB_DIR
log-error=$WORK/mysqld/mysqld.err
pid-file=$WORK/mysqld/mysqld.pid
default-storage-engine=ndbcluster
log_bin_trust_function_creators=1
mysqlx=0
performance_schema=0
EOF
"$RONDB_DIR/bin/ndb_mgmd" -f "$WORK/config.ini" --configdir="$WORK/mgmd" --initial --ndb-nodeid=65
sleep 2
"$RONDB_DIR/bin/ndbmtd" --ndb-connectstring="$CS" --ndb-nodeid=1 --initial
"$RONDB_DIR/bin/mysqld" --defaults-file="$WORK/my.cnf" --initialize-insecure
"$RONDB_DIR/bin/ndb_waiter" -c "$CS" --timeout=300 >/dev/null
"$RONDB_DIR/bin/mysqld" --defaults-file="$WORK/my.cnf" --daemonize >/dev/null
for _ in $(seq 1 60); do sql -e "select 1" >/dev/null 2>&1 && break; sleep 2; done

echo "== Loading schemas"
sql -e "create database hops; create database hopsworks; create database metastore; create database metastore3"
for f in $(grep -o '[a-z0-9_.-]*\.sql' "$HOPS_SCHEMA_DIR/create-tables.sh"); do
  sql hops < "$HOPS_SCHEMA_DIR/$f" > /dev/null
done
sql hopsworks < "$HOPSWORKS_DDL" > /dev/null
# The RonDB mysqld that Hopsworks runs puts InnoDB tables on NDB.
[ -n "$HIVE4_SCHEMA" ] && sed -E 's/ENGINE=(InnoDB|INNODB)/ENGINE=ndbcluster/' "$HIVE4_SCHEMA" | sql metastore
[ -n "$HIVE3_SCHEMA" ] && sed -E 's/ENGINE=(InnoDB|INNODB)/ENGINE=ndbcluster/' "$HIVE3_SCHEMA" | sql metastore3
sql < "$HERE/seed.sql"

python3 -I "$HERE/bulk_stub.py" "$STUB_PORT" "$WORK/bulk.jsonl" &
STUB_PID=$!

echo "== Scenario fs: hdfs_metadata_log and ops_log"
# As in a pod: OpenSearch by host name, the password from the environment, the log on stdout,
# and an EPIPE_ variable of the kind Kubernetes sets for a Service, which ePipe must ignore.
export EPIPE_PASSWORD=s3cret EPIPE_METRICS_SERVICE_HOST=10.0.0.1
start_epipe fs "hopsworks = true" "hivecleaner = false" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2" \
  "elastic_addr = localhost:$STUB_PORT" "username = epipe" "log_dir ="
unset EPIPE_PASSWORD EPIPE_METRICS_SERVICE_HOST
sql hopsworks -e "
INSERT INTO ops_log (op_id, op_on, op_type, project_id, dataset_id, inode_id) VALUES (119, 1, 0, 119, 3, 3), (1001, 0, 0, 119, 4, 4);"
wait_for "select count(*) from hopsworks.ops_log" 0 "ops_log consumed"
# The training datasets and feature store datasets, a dataset and a project deleted before ePipe read the log.
sql hopsworks -e "
INSERT INTO ops_log (op_id, op_on, op_type, project_id, dataset_id, inode_id)
VALUES (1002, 0, 0, 119, 7, 7), (1003, 0, 0, 119, 12, 12), (9999, 0, 0, 119, 20, 20), (9998, 1, 0, 9998, 21, 21);"
wait_for "select count(*) from hopsworks.ops_log" 0 "ops_log of excluded and deleted datasets consumed"
sql hops -e "
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 5, 1, 4, 4, 'café.csv', 0, 4, 4, 'café.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "add consumed"
sql hops -e "
INSERT INTO hdfs_xattrs (inode_id, namespace, name, value, num_parts, \`index\`) VALUES (5, 0, 'owner_note', CONVERT('{\"note\":\"résumé ✓\"}' USING utf8mb4), 1, 0);
UPDATE hdfs_inodes SET num_user_xattrs = 1 WHERE id = 5;
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 5, 2, 1, 0, 'owner_note', 10, 4, 4, 'café.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "xattr add consumed"
sql hops -e "
UPDATE hdfs_inodes SET size = 4321, logical_time = 3 WHERE id = 5;
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 5, 3, 4, 4, 'café.csv', 2, 4, 4, 'café.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "update consumed"
sql hops -e "
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 5, 4, 4, 4, 'café.csv', 1, 4, 4, 'café.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "delete consumed"
sql hops -e "
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (7, 8, 1, 7, 7, 'td.csv', 0, 7, 7, 'td.csv'),
       (12, 13, 1, 12, 12, 'part-0.parquet', 0, 12, 12, 'part-0.parquet');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "training dataset and feature group files consumed"
# td.csv moves into ds. HopsFS logs a ChangeDataset under ds, as both datasets have metadata enabled.
sql hops -e "
UPDATE hdfs_inodes SET partition_id = 4, parent_id = 4 WHERE id = 8;
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 8, 2, 4, 4, 'td.csv', 4, 4, 4, 'td.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "move into ds consumed"
sleep 1
stop_epipe
python3 -I "$HERE/check.py" fs "$WORK/bulk.jsonl" || FAILED=1
if grep -q "ePipe started" "$WORK/logs/fs.out"; then
  echo "PASS empty log_dir logs to stdout"
else
  echo "FAIL empty log_dir did not log to stdout"; FAILED=1
fi

echo "== Scenario reindex"
: > "$WORK/bulk.jsonl"
mkdir -p "$WORK/logs/reindex"
cat > "$WORK/reindex.ini" <<EOF
connection = $CS
log_level = 1
log_dir = $WORK/logs/reindex
elastic_addr = 127.0.0.1:$STUB_PORT
ewait_time = 500
reindex = true
reindex_of = all
EOF
LD_LIBRARY_PATH="$RONDB_DIR/lib" "$EPIPE" -c "$WORK/reindex.ini" > "$WORK/logs/reindex.out" 2>&1 || { echo "FAIL reindex exited non-zero"; FAILED=1; }
python3 -I "$HERE/check.py" reindex "$WORK/bulk.jsonl" || FAILED=1

echo "== Scenario inode_idx fallback: a cluster where inode_id_unique could not be built"
sql hops -e "ALTER TABLE hdfs_inodes DROP INDEX inode_id_unique"
start_epipe fallback "hopsworks = true" "hivecleaner = false" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
sql hops -e "
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 6, 2, 4, 4, 'data.csv', 2, 4, 4, 'data.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "update consumed"
stop_epipe
if grep -q "lookups by id use inode_idx" "$WORK"/logs/fallback/*.log; then
  echo "PASS inode lookups by id switched to inode_idx"
else
  echo "FAIL inode lookups by id did not switch to inode_idx"; FAILED=1
fi
python3 -I "$HERE/check.py" fallback "$WORK/bulk.jsonl" || FAILED=1

echo "== Scenario backlog: a log bigger than the room ePipe has for it"
sql < "$HERE/backlog.sql"
start_epipe backlog "hopsworks = true" "hivecleaner = false" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2" \
  "max_pending_events = 40" "elastic_concurrency = 4"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "630 log rows written while ePipe was down consumed with room for 40"
# One transaction, so one epoch, larger than the room: admitted whole or not at all.
sql hops -e "
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i + 1 FROM n WHERE i < 1299)
SELECT 4, i, 4, -1, -1, '-1', 2, 4, 4, CONCAT('f', i, '.csv') FROM n WHERE i % 10 <> 0;"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "an update of 270 files in one transaction consumed with room for 40"
sleep 1
stop_epipe
python3 -I "$HERE/check.py" backlog "$WORK/bulk.jsonl" || FAILED=1
expect_log backlog "hdfs_metadata_log caught up (start): 630 rows from the log" "the backlog read from the log in passes the room allows"
expect_log backlog "hdfs_metadata_log catches up from the log: the pipeline is full" "events that found no room read from the log"

echo "== Scenario lost: events RonDB drops when ePipe's event buffer is full"
start_epipe lost "hopsworks = true" "hivecleaner = false" "fs_mutations_tu = 100" "fs_mutations_tu = 100" "fs_mutations_tu = 2" \
  "eventbuffer_max_mb = 1"
# The first transaction overfills the 1 MB event buffer. RonDB then drops the events of the
# epoch after it, which the single-row changes written every 20 ms are certain to fall in.
sql hops -e "
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i + 1 FROM n WHERE i < 1149),
               t(lt) AS (SELECT 10 UNION ALL SELECT lt + 1 FROM t WHERE lt < 76)
SELECT 4, i, lt, -1, -1, '-1', 2, 4, 4, CONCAT('f', i, '.csv') FROM n, t;
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1150, 10, -1, -1, '-1', 2, 4, 4, 'f1150.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1151, 10, -1, -1, '-1', 2, 4, 4, 'f1151.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1152, 10, -1, -1, '-1', 2, 4, 4, 'f1152.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1153, 10, -1, -1, '-1', 2, 4, 4, 'f1153.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1154, 10, -1, -1, '-1', 2, 4, 4, 'f1154.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1155, 10, -1, -1, '-1', 2, 4, 4, 'f1155.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1156, 10, -1, -1, '-1', 2, 4, 4, 'f1156.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1157, 10, -1, -1, '-1', 2, 4, 4, 'f1157.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1158, 10, -1, -1, '-1', 2, 4, 4, 'f1158.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1159, 10, -1, -1, '-1', 2, 4, 4, 'f1159.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1160, 10, -1, -1, '-1', 2, 4, 4, 'f1160.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1161, 10, -1, -1, '-1', 2, 4, 4, 'f1161.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1162, 10, -1, -1, '-1', 2, 4, 4, 'f1162.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1163, 10, -1, -1, '-1', 2, 4, 4, 'f1163.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1164, 10, -1, -1, '-1', 2, 4, 4, 'f1164.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1165, 10, -1, -1, '-1', 2, 4, 4, 'f1165.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1166, 10, -1, -1, '-1', 2, 4, 4, 'f1166.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1167, 10, -1, -1, '-1', 2, 4, 4, 'f1167.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1168, 10, -1, -1, '-1', 2, 4, 4, 'f1168.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1169, 10, -1, -1, '-1', 2, 4, 4, 'f1169.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1170, 10, -1, -1, '-1', 2, 4, 4, 'f1170.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1171, 10, -1, -1, '-1', 2, 4, 4, 'f1171.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1172, 10, -1, -1, '-1', 2, 4, 4, 'f1172.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1173, 10, -1, -1, '-1', 2, 4, 4, 'f1173.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1174, 10, -1, -1, '-1', 2, 4, 4, 'f1174.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1175, 10, -1, -1, '-1', 2, 4, 4, 'f1175.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1176, 10, -1, -1, '-1', 2, 4, 4, 'f1176.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1177, 10, -1, -1, '-1', 2, 4, 4, 'f1177.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1178, 10, -1, -1, '-1', 2, 4, 4, 'f1178.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1179, 10, -1, -1, '-1', 2, 4, 4, 'f1179.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1180, 10, -1, -1, '-1', 2, 4, 4, 'f1180.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1181, 10, -1, -1, '-1', 2, 4, 4, 'f1181.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1182, 10, -1, -1, '-1', 2, 4, 4, 'f1182.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1183, 10, -1, -1, '-1', 2, 4, 4, 'f1183.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1184, 10, -1, -1, '-1', 2, 4, 4, 'f1184.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1185, 10, -1, -1, '-1', 2, 4, 4, 'f1185.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1186, 10, -1, -1, '-1', 2, 4, 4, 'f1186.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1187, 10, -1, -1, '-1', 2, 4, 4, 'f1187.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1188, 10, -1, -1, '-1', 2, 4, 4, 'f1188.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1189, 10, -1, -1, '-1', 2, 4, 4, 'f1189.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1190, 10, -1, -1, '-1', 2, 4, 4, 'f1190.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1191, 10, -1, -1, '-1', 2, 4, 4, 'f1191.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1192, 10, -1, -1, '-1', 2, 4, 4, 'f1192.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1193, 10, -1, -1, '-1', 2, 4, 4, 'f1193.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1194, 10, -1, -1, '-1', 2, 4, 4, 'f1194.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1195, 10, -1, -1, '-1', 2, 4, 4, 'f1195.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1196, 10, -1, -1, '-1', 2, 4, 4, 'f1196.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1197, 10, -1, -1, '-1', 2, 4, 4, 'f1197.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1198, 10, -1, -1, '-1', 2, 4, 4, 'f1198.csv'); DO SLEEP(0.02);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1199, 10, -1, -1, '-1', 2, 4, 4, 'f1199.csv'); DO SLEEP(0.02);"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "10,100 log rows consumed"
sleep 1
stop_epipe
python3 -I "$HERE/check.py" lost "$WORK/bulk.jsonl" || FAILED=1
expect_log lost "hdfs_metadata_log catches up from the log: events lost" "the overflow of the event buffer seen"
if grep -qE "caught up \(events lost[^)]*\): [1-9][0-9]* rows from the log" "$WORK"/logs/lost/*.log; then
  echo "PASS the rows whose events were dropped read from the log"
else
  echo "FAIL no rows read from the log after events were dropped"; FAILED=1
fi

echo "== Scenario restart: RonDB fails and comes back while ePipe runs"
start_epipe restart "hopsworks = true" "hivecleaner = false" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2"
sql hops -e "INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1001, 200, -1, -1, '-1', 2, 4, 4, 'f1001.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "update before the failure consumed"
pkill -9 -f "ndbmtd --ndb-connectstring=$CS" || true
sleep 5
"$RONDB_DIR/bin/ndbmtd" --ndb-connectstring="$CS" --ndb-nodeid=1
"$RONDB_DIR/bin/ndb_waiter" -c "$CS" --timeout=300 >/dev/null
sql_retry hops -e "INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1002, 200, -1, -1, '-1', 2, 4, 4, 'f1002.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "update after RonDB came back consumed"
sleep 1
stop_epipe
python3 -I "$HERE/check.py" restart "$WORK/bulk.jsonl" || FAILED=1
expect_log restart "hdfs_metadata_log: cluster failure; subscribing to its events again" "the tailer saw the cluster failure"
expect_log restart "hdfs_metadata_log caught up (cluster failure)" "the tailer subscribed again and read what it missed"

HIVE_COUNTS="select concat_ws(' ', (select count(*) from TBLS), (select count(*) from TABLE_PARAMS), (select count(*) from TAB_COL_STATS), (select count(*) from SDS), (select count(*) from SD_PARAMS), (select count(*) from CDS), (select count(*) from COLUMNS_V2), (select count(*) from SERDES), (select count(*) from SERDE_PARAMS))"

if [ -n "$HIVE3_SCHEMA" ]; then
  echo "== Scenario hive3: the cleaner deletes what dropping TBLS leaves behind"
  sql metastore3 < "$HERE/hive3_table.sql"
  start_epipe hive3 "hopsworks = false" "hivecleaner = true" "hive_meta_database = metastore3"
  sql metastore3 -e "DELETE FROM TBLS WHERE TBL_ID = 1"
  wait_for "use metastore3; $HIVE_COUNTS" "0 0 0 0 0 0 0 0 0" "every row of the dropped table removed"
  stop_epipe
fi

if [ -n "$HIVE4_SCHEMA" ]; then
  echo "== Scenario hive4: Hive drops its own rows and the cleaner finds nothing to do"
  sql metastore < "$HERE/hive4_table.sql"
  start_epipe hive4 "hopsworks = false" "hivecleaner = true" "hive_meta_database = metastore"
  sql metastore < "$HERE/hive4_drop.sql"
  wait_for "use metastore; $HIVE_COUNTS" "0 0 0 0 0 0 0 0 0" "table dropped"
  sleep 5
  stop_epipe
fi

[ "$FAILED" = 0 ] && echo "== ALL PASSED" || echo "== FAILURES, logs in $WORK/logs"
exit $FAILED
