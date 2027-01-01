#!/bin/bash
# End-to-end test of ePipe against a throwaway single-node RonDB cluster.
# See README.md for the inputs.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
: "${RONDB_DIR:?set RONDB_DIR to an extracted RonDB release tarball}"
: "${HOPS_SCHEMA_DIR:?set HOPS_SCHEMA_DIR to the schema/ directory of hops-metadata-dal-impl-ndb-enterprise}"
: "${HOPSWORKS_DDL:?set HOPSWORKS_DDL to V4.0.0__initial_tables.sql from hopsworks-ee}"
EPIPE=${EPIPE:-$HERE/../../build/ePipe}
WORK=${WORK:-$HERE/work}
PORT=${PORT:-41186}
MGM_PORT=$PORT
NDBD_PORT=$((PORT + 1))
MYSQL_PORT=$((PORT + 2))
STUB_PORT=$((PORT + 3))
METRICS_PORT=$((PORT + 4))
BUSY_PORT=$((PORT + 5))
CS=127.0.0.1:$MGM_PORT
# The HopsFS file system seed.sql writes, and another one.
BP1=BP-1-127.0.0.1-1700000000000
BP2=BP-2-127.0.0.1-1700000000001
BP2_STORAGE_INFO="X'14FFFFFFC9140000038F16094349442D6974657374150000018BCFE56800161C42502D322D3132372E302E302E312D3137303030303030303030303116094E414D455F4E4F4445'"

rm -rf "$WORK"
mkdir -p "$WORK"/{mgmd,ndbd,mysqld,logs}
FAILED=0
EPIPE_PID=""
STUB_PID=""
BUSY_PID=""

sql() { "$RONDB_DIR/bin/mysql" -uroot -h127.0.0.1 -P"$MYSQL_PORT" "$@"; }

cleanup() {
  [ -n "$EPIPE_PID" ] && kill "$EPIPE_PID" 2>/dev/null || true
  [ -n "$STUB_PID" ] && kill "$STUB_PID" 2>/dev/null || true
  [ -n "$BUSY_PID" ] && kill "$BUSY_PID" 2>/dev/null || true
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

write_ini() {
  local name=$1; shift
  {
    echo "connection = $CS"
    echo "database = hops"
    echo "meta_database = hopsworks"
    echo "poll_maxTimeToWait = 1000"
    echo "log_level = 1"
    printf '%s\n' "$@" | grep -q '^log_dir' || echo "log_dir = $WORK/logs/$name"
    printf '%s\n' "$@" | grep -q '^elastic_addr' || echo "elastic_addr = 127.0.0.1:$STUB_PORT"
    printf '%s\n' "$@" | grep -q '^ewait_time' || echo "ewait_time = 500"
    printf '%s\n' "$@" | grep -q '^stats' || echo "stats = false"
    printf '%s\n' "$@"
  } > "$WORK/$name.ini"
  mkdir -p "$WORK/logs/$name"
}

start_epipe() {
  local name=$1
  write_ini "$@"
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

# Passes when ePipe, run with the config lines given, exits non-zero with the line in its log.
expect_exit() {
  local name=$1 line=$2 what=$3; shift 3
  write_ini "$name" "$@"
  local rc=0
  LD_LIBRARY_PATH="$RONDB_DIR/lib" timeout 120 "$EPIPE" -c "$WORK/$name.ini" > "$WORK/logs/$name.out" 2>&1 || rc=$?
  if [ "$rc" = 0 ] || [ "$rc" = 124 ]; then
    echo "FAIL $what: exit code $rc"; FAILED=1
  else
    expect_log "$name" "$line" "$what"
  fi
}

# Passes when the running ePipe exits non-zero within 120 s with the line in its log.
wait_exit() {
  local name=$1 line=$2 what=$3 rc=0
  for _ in $(seq 1 120); do kill -0 "$EPIPE_PID" 2>/dev/null || break; sleep 1; done
  if kill -0 "$EPIPE_PID" 2>/dev/null; then
    echo "FAIL $what: ePipe still runs"; FAILED=1
    stop_epipe
    return
  fi
  wait "$EPIPE_PID" || rc=$?
  EPIPE_PID=""
  if [ "$rc" = 0 ]; then
    echo "FAIL $what: exit code 0"; FAILED=1
  else
    expect_log "$name" "$line" "$what"
  fi
}

# The HopsFS block pool the stub's projects index is marked with.
marker() {
  python3 -I -c 'import json, sys, urllib.request
try:
    m = json.load(urllib.request.urlopen(sys.argv[1]))
except Exception:
    m = {}
print(m.get("projects", {}).get("mappings", {}).get("_meta", {}).get("epipe", {}).get("hopsfs_block_pool", ""))' \
    "http://127.0.0.1:$STUB_PORT/projects/_mapping"
}

# The version of the documents the stub's projects index is marked with.
documents() {
  python3 -I -c 'import json, sys, urllib.request
try:
    m = json.load(urllib.request.urlopen(sys.argv[1]))
except Exception:
    m = {}
print(m.get("projects", {}).get("mappings", {}).get("_meta", {}).get("epipe", {}).get("documents", ""))' \
    "http://127.0.0.1:$STUB_PORT/projects/_mapping"
}

# Creates the stub's projects index if it is missing and replaces the _meta of its mapping.
set_meta() {
  python3 -I -c 'import sys, urllib.request
for path, body in (("/projects", b""), ("/projects/_mapping", sys.argv[2].encode())):
    try:
        urllib.request.urlopen(urllib.request.Request(sys.argv[1] + path, data=body, method="PUT"))
    except urllib.error.HTTPError:
        pass' "http://127.0.0.1:$STUB_PORT" "{\"_meta\": $1}"
}

# The method and path of each index operation since index.jsonl was emptied.
index_ops() {
  python3 -I -c 'import json, sys; print(" ".join(json.loads(l)["method"] + " " + json.loads(l)["path"] for l in open(sys.argv[1])))' \
    "$WORK/index.jsonl"
}

# Polls until the index is marked with the block pool; fails after 60 s.
wait_marker() {
  local expected=$1 what=$2
  for _ in $(seq 1 60); do
    [ "$(marker)" = "$expected" ] && { echo "PASS $what"; return 0; }
    sleep 1
  done
  echo "FAIL $what: '$(marker)' != '$expected'"
  FAILED=1
}

# Retries a statement while RonDB comes back.
sql_retry() {
  for _ in $(seq 1 60); do sql "$@" 2>/dev/null && return 0; sleep 2; done
  sql "$@"
}

stop_epipe() {
  local rc=0
  kill -0 "$EPIPE_PID" 2>/dev/null || { echo "FAIL ePipe died"; FAILED=1; }
  kill "$EPIPE_PID" 2>/dev/null || true
  wait "$EPIPE_PID" 2>/dev/null || rc=$?
  [ "$rc" = 0 ] || { echo "FAIL ePipe exited with $rc on SIGTERM"; FAILED=1; }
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
MaxDMLOperationsPerTransaction=12000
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
sql -e "create database hops; create database hopsworks"
for f in $(grep -o '[a-z0-9_.-]*\.sql' "$HOPS_SCHEMA_DIR/create-tables.sh"); do
  sql hops < "$HOPS_SCHEMA_DIR/$f" > /dev/null
done
sql hopsworks < "$HOPSWORKS_DDL" > /dev/null
sql < "$HERE/seed.sql"

python3 -I "$HERE/bulk_stub.py" "$STUB_PORT" "$WORK/bulk.jsonl" "$WORK/index.jsonl" &
STUB_PID=$!
python3 -I "$HERE/bulk_stub.py" "$BUSY_PORT" &
BUSY_PID=$!
for _ in $(seq 1 60); do (exec 3<>"/dev/tcp/127.0.0.1/$STUB_PORT") 2>/dev/null && break; sleep 1; done

echo "== Scenario fs: hdfs_metadata_log and ops_log"
# As in a pod: OpenSearch by host name, the password from the environment, the log on stdout,
# and an EPIPE_ variable of the kind Kubernetes sets for a Service, which ePipe must ignore.
export EPIPE_PASSWORD=s3cret EPIPE_METRICS_SERVICE_HOST=10.0.0.1
# Already current, so the log tests see only what the logs make ePipe write.
set_meta "{\"epipe\": {\"hopsfs_block_pool\": \"$BP1\", \"documents\": 6}}"
start_epipe fs "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2" \
  "elastic_addr = localhost:$STUB_PORT" "username = epipe" "log_dir =" "hivecleaner = false"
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
# As HopsFS logs a move to a folder with metadata off.
sql hops -e "
UPDATE hdfs_inodes SET partition_id = 14, parent_id = 14 WHERE id = 5;
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 5, 4, 4, 4, 'café.csv', 1, 4, 4, 'café.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "delete consumed"
sql hops -e "UPDATE hdfs_inodes SET partition_id = 4, parent_id = 4 WHERE id = 5;"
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
expect_log fs "Ignoring option hivecleaner" "an option of an earlier version only warned about"
expect_log fs "Index projects was built from HopsFS block pool $BP1, which RonDB holds" \
  "an index of the file system RonDB holds, with current documents, kept"

echo "== Scenario reindex: RonDB holds another HopsFS than the index was built from"
sql hops -e "UPDATE hdfs_variables SET value = $BP2_STORAGE_INFO WHERE id = 4"
expect_exit other "RonDB holds HopsFS block pool $BP2, while index projects was built from block pool $BP1" \
  "ePipe exits when RonDB holds another file system" "hopsworks = true"
: > "$WORK/index.jsonl"
start_epipe reindex "hopsworks = true" "reindex = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
wait_marker "$BP2" "the rebuilt index marked with the new file system"
sleep 1
stop_epipe
expect_log reindex "Rebuilding index projects from HopsFS block pool $BP2 in place of block pool $BP1" "reindex = true rebuilds"
if [ "$(index_ops)" = "DELETE /projects PUT /projects PUT /projects/_mapping PUT /projects/_mapping" ]; then
  echo "PASS the index emptied, rebuilt and marked, in that order"
else
  echo "FAIL index operations: $(cat "$WORK/index.jsonl")"; FAILED=1
fi
python3 -I "$HERE/check.py" reindex "$WORK/bulk.jsonl" || FAILED=1
: > "$WORK/index.jsonl"
touch "$WORK/no-route"
start_epipe reindex-again "hopsworks = true" "reindex = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
stop_epipe
if [ -e "$WORK/no-route" ]; then
  echo "FAIL ePipe did not ask for the mapping"; FAILED=1
fi
expect_log reindex-again "Index projects was built from HopsFS block pool $BP2, which RonDB holds" "reindex = true left on"
if [ -s "$WORK/index.jsonl" ]; then
  echo "FAIL the index rebuilt again: $(cat "$WORK/index.jsonl")"; FAILED=1
else
  echo "PASS an index built from the file system RonDB holds is not rebuilt, nor taken for missing when a proxy answers 404"
fi

echo "== Scenario upgrade: an index built by the previous ePipe, then an unmarked one"
set_meta "{\"epipe\": {\"hopsfs_block_pool\": \"$BP2\"}}"
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled, modification_time)
VALUES (4, 4, '.git', 80, 2, 2, 0, 0, 1, 0, 1, 0, 1700000000800),
       (80, 80, 'config', 81, 2, 2, 7, 0, 0, 0, 1, 0, 1700000000801),
       (80, 80, 'hooks', 82, 2, 2, 0, 0, 1, 0, 1, 0, 1700000000802),
       (82, 82, 'push.sh', 83, 2, 2, 7, 0, 0, 0, 1, 0, 1700000000803);"
: > "$WORK/index.jsonl"
start_epipe upgrade "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
for _ in $(seq 1 60); do [ "$(documents)" = 6 ] && break; sleep 1; done
sleep 1
stop_epipe
expect_log upgrade "Rebuilding index projects from HopsFS block pool $BP2: its documents are from another version of ePipe" \
  "an index with documents of the previous version rebuilt without reindex = true"
if [ "$(index_ops)" = "DELETE /projects PUT /projects PUT /projects/_mapping PUT /projects/_mapping" ] && [ "$(documents)" = 6 ]; then
  echo "PASS the index emptied, rebuilt and marked with documents 6"
else
  echo "FAIL index operations: $(cat "$WORK/index.jsonl"), documents '$(documents)'"; FAILED=1
fi
if python3 -I -c 'import json, sys
create = [json.loads(l) for l in open(sys.argv[1]) if json.loads(l)["method"] == "PUT" and json.loads(l)["path"] == "/projects"][0]
body = json.loads(create["body"])
fields = body["mappings"]["properties"]
sys.exit(0 if fields["modification_time"]["type"] == "date" and fields["extension"]["type"] == "keyword"
         and fields["is_dir"]["type"] == "boolean" and fields["top_dir"]["type"] == "keyword"
         and fields["hidden"]["type"] == "boolean"
         and fields["tags"]["type"] == "nested" and fields["tags"]["properties"]["schema"]["type"] == "keyword"
         and fields["name"]["fields"]["sort"]["normalizer"] == "epipe_lowercase"
         and "epipe_lowercase" in body["settings"]["analysis"]["normalizer"] else 1)' "$WORK/index.jsonl"; then
  echo "PASS the index created with the fields ePipe writes"
else
  echo "FAIL the index created without the fields ePipe writes: $(head -c 600 "$WORK/index.jsonl")"; FAILED=1
fi
python3 -I "$HERE/check.py" upgrade "$WORK/bulk.jsonl" || FAILED=1
python3 -I -c 'import sys, urllib.request
urllib.request.urlopen(urllib.request.Request(sys.argv[1], method="DELETE"))' "http://127.0.0.1:$STUB_PORT/projects"
: > "$WORK/index.jsonl"
touch "$WORK/drop"
start_epipe unmarked "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
wait_marker "$BP2" "a missing index rebuilt and marked"
stop_epipe
expect_log unmarked "Index projects was deleted while ePipe rebuilt it; rebuilding it again" "an index deleted during its rebuild rebuilt again"
if [ "$(index_ops)" = "DELETE /projects PUT /projects PUT /projects/_mapping DELETE /projects PUT /projects PUT /projects/_mapping PUT /projects/_mapping" ]; then
  echo "PASS only the index of the second rebuild marked as complete"
else
  echo "FAIL index operations: $(cat "$WORK/index.jsonl")"; FAILED=1
fi
expect_log unmarked "Rebuilding index projects from HopsFS block pool $BP2: it records no file system" \
  "a missing index rebuilt from what RonDB holds"
python3 -I "$HERE/check.py" reindex "$WORK/bulk.jsonl" || FAILED=1

echo "== Scenario added: Hopsworks adds a dataset that already holds files"
# photos has metadata on, as when Hopsworks turns search on for a dataset; plainset has it off.
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled, modification_time)
VALUES (3, 3, 'photos', 50, 2, 2, 0, 0, 1, 0, 0, 1, 1700000000500),
       (50, 50, 'cat.png', 51, 2, 2, 7, 0, 0, 0, 1, 0, 1700000000501),
       (50, 50, '2026', 52, 2, 2, 0, 0, 1, 0, 1, 0, 1700000000502),
       (52, 52, 'dog.png', 53, 2, 2, 9, 0, 0, 0, 1, 0, 1700000000503),
       (3, 3, 'plainset', 54, 2, 2, 0, 0, 1, 0, 0, 0, 1700000000504),
       (54, 54, 'hidden.png', 55, 2, 2, 5, 0, 0, 0, 1, 0, 1700000000505),
       (50, 50, 'part-0.tmp', 58, 2, 2, 0, 0, 0, 1, 1, 0, 1700000000508),
       (50, 50, '.cache', 84, 2, 2, 0, 0, 1, 0, 1, 0, 1700000000804),
       (84, 84, 'thumb.png', 85, 2, 2, 3, 0, 0, 0, 1, 0, 1700000000805),
       (50, 50, '.DS_Store', 86, 2, 2, 3, 0, 0, 0, 1, 0, 1700000000806);"
sql hopsworks -e "
INSERT INTO dataset (id, inode_name, projectId, description, public_ds, searchable, dstype)
VALUES (1050, 'photos', 119, 'photos', 0, 1, 0), (1051, 'plainset', 119, 'plain', 0, 0, 0);"
start_epipe added "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
sql hopsworks -e "
INSERT INTO ops_log (op_id, op_on, op_type, project_id, dataset_id, inode_id) VALUES (1050, 0, 0, 119, 50, 50), (1051, 0, 0, 119, 54, 54);"
wait_for "select count(*) from hopsworks.ops_log" 0 "the Adds of both datasets consumed"
# A file added two directories below photos/2026, and one below photos/.cache, so their place is found by walking up.
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled, modification_time)
VALUES (52, 52, 'sub', 56, 2, 2, 0, 0, 1, 0, 1, 0, 1700000000506),
       (56, 56, 'bird.png', 57, 2, 2, 3, 0, 0, 0, 1, 0, 1700000000507),
       (84, 84, 'v2', 87, 2, 2, 0, 0, 1, 0, 1, 0, 1700000000807),
       (87, 87, 'large.png', 88, 2, 2, 3, 0, 0, 0, 1, 0, 1700000000808);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (50, 57, 1, 56, 56, 'bird.png', 0, 56, 56, 'bird.png'), (50, 88, 1, 87, 87, 'large.png', 0, 87, 87, 'large.png');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "the adds of two files deep in photos consumed"
sleep 1
cp "$WORK/bulk.jsonl" "$WORK/bulk-added.jsonl"
# HopsFS logs the rename of a directory within a dataset for the directory alone.
sql hops -e "
UPDATE hdfs_inodes SET name = '2027', logical_time = 2 WHERE id = 52;
UPDATE hdfs_inodes SET name = 'cache', logical_time = 2 WHERE id = 84;
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (50, 52, 2, 50, 50, '2027', 3, 50, 50, '2027'), (50, 84, 2, 50, 50, 'cache', 3, 50, 50, 'cache');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "the renames of two directories consumed"
sql hopsworks -e "
UPDATE dataset SET description = 'holiday photos' WHERE id = 1050;
INSERT INTO ops_log (op_id, op_on, op_type, project_id, dataset_id, inode_id) VALUES (1050, 0, 2, 119, 50, 50);"
wait_for "select count(*) from hopsworks.ops_log" 0 "the change of a dataset consumed"
stop_epipe
python3 -I "$HERE/check.py" moved "$WORK/bulk.jsonl" || FAILED=1
expect_log added "Dataset photos [50] indexed with the 6 files/directories already in it" \
  "the files already in a dataset with metadata on indexed when it is added"
python3 -I "$HERE/check.py" added "$WORK/bulk-added.jsonl" || FAILED=1

echo "== Scenario tags: a file's schematized tags, per schema and legacy, in the nested tags field"
sql hops < "$HERE/tags.sql"
sql hopsworks -e "INSERT INTO dataset (id, inode_name, projectId, description, public_ds, searchable, dstype) VALUES (1060, 'tagged', 119, 'tags', 0, 1, 0);"
start_epipe tags "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
sql hopsworks -e "INSERT INTO ops_log (op_id, op_on, op_type, project_id, dataset_id, inode_id) VALUES (1060, 0, 0, 119, 60, 60);"
wait_for "select count(*) from hopsworks.ops_log" 0 "the Add of the tagged dataset consumed"
sleep 2
cp "$WORK/bulk.jsonl" "$WORK/bulk-walk.jsonl"
python3 -I "$HERE/check.py" tags-walk "$WORK/bulk-walk.jsonl" || FAILED=1
sql hops < "$HERE/tags-change.sql"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a tag added and another deleted outside Hopsworks consumed"
sleep 1
stop_epipe
python3 -I "$HERE/check.py" tags-live "$WORK/bulk.jsonl" || FAILED=1

echo "== Scenario moves: rows whose file has moved since they were written"
insert_log() {
  echo "INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES $1;"
}
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled, num_user_xattrs, num_sys_xattrs)
VALUES (4, 4, 'held-dir', 70, 2, 2, 0, 0, 1, 0, 2, 0, 0, 0), (4, 4, 'now.csv', 71, 2, 2, 1, 0, 0, 0, 2, 0, 1, 1),
       (50, 50, 'moved.csv', 72, 2, 2, 1, 0, 0, 0, 2, 0, 0, 0), (4, 4, 'alice', 73, 2, 2, 0, 0, 1, 0, 1, 0, 0, 0),
       (73, 73, 'sub', 74, 2, 2, 0, 0, 1, 0, 1, 0, 0, 0), (74, 74, 'a.txt', 75, 2, 2, 1, 0, 0, 0, 1, 0, 0, 0),
       (4, 4, 'bob', 76, 2, 2, 0, 0, 1, 0, 1, 0, 0, 0), (4, 4, 'back.csv', 79, 2, 2, 1, 0, 0, 0, 1, 0, 2, 0),
       (4, 4, 'open.csv', 92, 2, 2, 0, 0, 0, 1, 1, 0, 0, 0);
INSERT INTO hdfs_xattrs (inode_id, namespace, name, value, num_parts, \`index\`) VALUES (71, 0, 'note', '{\"a\":1}', 1, 0), (71, 1, 'internal', '{\"b\":2}', 1, 0),
       (79, 0, 'note', '{\"a\":1}', 1, 0), (79, 0, 'tag.owner', '{\"schema_id\":6,\"value\":\"1\"}', 1, 0);"
start_epipe moves "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
sql hops -e "$(insert_log "(4, 71, 1, 4, 4, 'before.csv', 0, 4, 4, 'before.csv'), (4, 71, 2, 1, 1, 'internal', 10, 4, 4, 'before.csv'), (4, 72, 1, 50, 50, 'moved.csv', 0, 50, 50, 'moved.csv'), (4, 75, 1, 74, 74, 'a.txt', 0, 74, 74, 'a.txt'), (4, 79, 1, 4, 4, 'back.csv', 0, 4, 4, 'back.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "rows of files that moved since consumed"
# A file leaves, loses its xattrs where HopsFS logs no changes, and is back before ePipe reads the first of its rows.
sql hops -e "DELETE FROM hdfs_xattrs WHERE inode_id = 79; UPDATE hdfs_inodes SET num_user_xattrs = 0 WHERE id = 79;
$(insert_log "(4, 79, 2, 4, 4, 'back.csv', 1, 4, 4, 'back.csv'), (4, 79, 3, 4, 4, 'back.csv', 0, 4, 4, 'back.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a file's short time outside the dataset consumed"
# As HopsFS logs a move to a folder with metadata off, and one back.
sql hops -e "UPDATE hdfs_inodes SET partition_id = 14, parent_id = 14 WHERE id = 74;
$(insert_log "(4, 74, 2, 73, 73, 'sub', 1, 73, 73, 'sub'), (4, 75, 2, 74, 74, 'a.txt', 1, 74, 74, 'a.txt')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a folder that left the dataset consumed"
sql hops -e "UPDATE hdfs_inodes SET partition_id = 76, parent_id = 76 WHERE id = 74;
$(insert_log "(4, 74, 3, 76, 76, 'sub', 0, 76, 76, 'sub'), (4, 75, 3, 74, 74, 'a.txt', 0, 74, 74, 'a.txt')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "its return consumed"
# A row of a dataset that was deleted after the file moved out of it, and one of a file that went with it.
sql hops -e "$(insert_log "(999, 75, 4, 74, 74, 'a.txt', 3, 74, 74, 'a.txt'), (999, 998, 4, 999, 999, 'gone.txt', 3, 999, 999, 'gone.txt')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "rows of a deleted dataset consumed"
# Rows whose events RonDB did not deliver come after the newer rows of their file: of its move out, of its time in a
# dataset that is not indexed, of an xattr that was removed and set again, and of the xattrs of a file that is gone and
# of one that left. A file that is still open came back without a row.
sql hops -e "$(insert_log "(4, 75, 5, 74, 74, 'a.txt', 1, 74, 74, 'a.txt'), (7, 75, 5, 74, 74, 'a.txt', 2, 74, 74, 'a.txt'), (4, 71, 3, 1, 0, 'note', 13, 4, 4, 'now.csv'), (4, 997, 3, 1, 0, 'note', 12, 4, 4, 'gone.csv'), (4, 997, 4, 1, 0, 'tag.owner', 13, 4, 4, 'gone.csv'), (4, 15, 3, 1, 0, 'note', 13, 4, 4, 'run.log'), (4, 92, 1, 4, 4, 'open.csv', 1, 4, 4, 'open.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "rows that come late consumed"
# The Add of a dataset whose directory is gone, while Hopsworks still has to delete the dataset itself.
sql hopsworks -e "INSERT INTO dataset (id, inode_name, projectId, description, public_ds, searchable, dstype) VALUES (1070, 'leaving', 119, '', 0, 1, 0);
INSERT INTO ops_log (op_id, op_on, op_type, project_id, dataset_id, inode_id) VALUES (1070, 0, 0, 119, 996, 996);"
wait_for "select count(*) from hopsworks.ops_log" 0 "the Add of a dataset being deleted consumed"
# A dataset that is deleted while ePipe walks it: OpenSearch does not answer for the file in it.
touch "$WORK/hold"
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled, num_user_xattrs, num_sys_xattrs)
VALUES (3, 3, 'brief', 90, 2, 2, 0, 0, 1, 0, 1, 1, 0, 0), (90, 90, 'held-dir.csv', 91, 2, 2, 1, 0, 0, 0, 1, 0, 0, 0);"
sql hopsworks -e "INSERT INTO dataset (id, inode_name, projectId, description, public_ds, searchable, dstype) VALUES (1090, 'brief', 119, '', 0, 1, 0);
INSERT INTO ops_log (op_id, op_on, op_type, project_id, dataset_id, inode_id) VALUES (1090, 0, 0, 119, 90, 90);"
for _ in $(seq 1 30); do grep -qF 'held-dir.csv' "$WORK/bulk.jsonl" && break; sleep 1; done
sql hops -e "DELETE FROM hdfs_inodes WHERE id IN (90, 91);
$(insert_log "(90, 91, 2, 90, 90, 'held-dir.csv', 1, 90, 90, 'held-dir.csv'), (90, 90, 2, 3, 3, 'brief', 1, 3, 3, 'brief')")"
wait_for "select count(*) from hops.hdfs_metadata_log where inode_id = 90" 0 "the row of its deletion consumed"
rm "$WORK/hold"
wait_for "select count(*) from hopsworks.ops_log" 0 "the Add of a dataset deleted meanwhile consumed"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "the row of its file consumed"
sql hopsworks -e "DELETE FROM dataset WHERE id IN (1070, 1090);"
sleep 1
cp "$WORK/bulk.jsonl" "$WORK/bulk-moves.jsonl"
python3 -I "$HERE/check.py" moves "$WORK/bulk-moves.jsonl" || FAILED=1
# An empty directory, so nothing below it keeps the walk busy.
touch "$WORK/hold"
sql hops -e "$(insert_log "(4, 70, 2, 4, 4, 'held-dir', 3, 4, 4, 'held-dir')")"
for _ in $(seq 1 30); do grep -qF 'held-dir\"' "$WORK/bulk.jsonl" && break; sleep 1; done
sleep 3
wait_for "select count(*) from hops.hdfs_metadata_log" 1 "the log row of a directory's rename kept until OpenSearch has the directory"
kill -9 "$EPIPE_PID"; wait "$EPIPE_PID" 2>/dev/null || true; EPIPE_PID=""
rm "$WORK/hold"
start_epipe held "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2" "lru_cap = 2"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "the rename read again after ePipe was killed"
# With room for two directories: bob is one of them when bob/sub is looked up, and then bob is renamed.
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled, num_user_xattrs, num_sys_xattrs)
VALUES (70, 70, 'h.txt', 77, 2, 2, 1, 0, 0, 0, 1, 0, 0, 0), (76, 76, 'b.txt', 78, 2, 2, 1, 0, 0, 0, 1, 0, 0, 0);"
for row in "(4, 77, 1, 70, 70, 'h.txt', 0, 70, 70, 'h.txt')" "(4, 78, 1, 76, 76, 'b.txt', 0, 76, 76, 'b.txt')" "(4, 75, 4, 74, 74, 'a.txt', 0, 74, 74, 'a.txt')"; do
  sql hops -e "$(insert_log "$row")"
  wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a file's row consumed"
done
sql hops -e "UPDATE hdfs_inodes SET name = 'carol' WHERE id = 76; $(insert_log "(4, 76, 2, 4, 4, 'carol', 3, 4, 4, 'carol')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "the rename of a cached directory consumed"
sleep 1
stop_epipe
python3 -I "$HERE/check.py" held "$WORK/bulk.jsonl" || FAILED=1

echo "== Scenario faults: requests OpenSearch turns down"
start_epipe faults "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 50" "fs_mutations_tu = 2" \
  "elastic_concurrency = 1" "elastic_batch = 1000000" "stats = true" "metricsServer = 127.0.0.1:$METRICS_PORT"
metrics() {
  python3 -I -c 'import sys, urllib.request; print(urllib.request.urlopen(sys.argv[1]).read().decode())' \
    "http://127.0.0.1:$METRICS_PORT/metrics"
}
if grep -qx 'epipe_fs_num_processed_events{scope="all_time"} 0' <<< "$(metrics)"; then
  echo "PASS the metrics count processed events from 0"
else
  echo "FAIL the metrics have no count of processed events before the first"; FAILED=1
fi
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled)
VALUES (4, 4, 'reject.csv', 2001, 2, 2, 1, 0, 0, 0, 1, 0), (4, 4, 'busy.csv', 2002, 2, 2, 1, 0, 0, 0, 1, 0),
       (4, 4, 'too-large-1.csv', 2003, 2, 2, 1, 0, 0, 0, 1, 0), (4, 4, 'too-large-2.csv', 2004, 2, 2, 1, 0, 0, 0, 1, 0),
       (4, 4, 'xattrs.csv', 2005, 2, 2, 1, 0, 0, 0, 1, 0), (4, 4, 'after.csv', 2006, 2, 2, 1, 0, 0, 0, 1, 0),
       (4, 4, '“Ana’s” – €5.csv', 2007, 2, 2, 1, 0, 0, 0, 1, 0);
INSERT INTO hdfs_xattrs (inode_id, namespace, name, value, num_parts, \`index\`) VALUES (2005, 0, 'blob', X'FF41', 1, 0), (2005, 0, 'zero', X'310061', 1, 0),
  (2005, 0, 'deep', REPEAT('[', 13000), 4, 0), (2005, 0, 'deep', REPEAT('[', 13000), 4, 1),
  (2005, 0, 'deep', REPEAT('[', 13000), 4, 2), (2005, 0, 'deep', REPEAT('[', 13000), 4, 3),
  (2005, 0, 'big', REPEAT('x', 13000), 6, 0), (2005, 0, 'big', REPEAT('x', 13000), 6, 1),
  (2005, 0, 'big', REPEAT('x', 13000), 6, 2), (2005, 0, 'big', REPEAT('x', 13000), 6, 3),
  (2005, 0, 'big', REPEAT('x', 13000), 6, 4), (2005, 0, 'big', REPEAT('x', 13000), 6, 5);
$(insert_log "(4, 2001, 1, 4, 4, 'reject.csv', 0, 4, 4, 'reject.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "the log row of a rejected document consumed"
sql hops -e "$(insert_log "(4, 2002, 1, 4, 4, 'busy.csv', 0, 4, 4, 'busy.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a document OpenSearch was too busy for consumed"
sql hops -e "$(insert_log "(4, 2003, 1, 4, 4, 'too-large-1.csv', 0, 4, 4, 'too-large-1.csv'), (4, 2004, 1, 4, 4, 'too-large-2.csv', 0, 4, 4, 'too-large-2.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a request too large consumed"
sql hops -e "$(insert_log "(4, 2005, 2, 1, 0, 'blob', 10, 4, 4, 'xattrs.csv'), (4, 2005, 3, 1, 0, 'a\"b', 13, 4, 4, 'xattrs.csv'), (4, 2005, 4, 4, 0, 'deep', 10, 4, 4, 'xattrs.csv'), (4, 2005, 5, 6, 0, 'big', 10, 4, 4, 'xattrs.csv'), (4, 2005, 6, 1, 0, 'zero', 10, 4, 4, 'xattrs.csv'), (4, 2006, 1, 4, 4, 'after.csv', 0, 4, 4, 'after.csv'), (4, 2007, 1, 4, 4, '“Ana’s” – €5.csv', 0, 4, 4, '“Ana’s” – €5.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "xattrs with unusual bytes and names consumed"
sleep 1
METRICS=$(metrics)
if grep -qx "epipe_fs_rejected_documents_total 1" <<< "$METRICS"; then
  echo "PASS the metrics count the rejected document"
else
  echo "FAIL the metrics do not count the rejected document"; FAILED=1
fi
if grep -qx "epipe_fs_following_logs 1" <<< "$METRICS"; then
  echo "PASS the metrics say ePipe follows the logs"
else
  echo "FAIL the metrics do not say ePipe follows the logs"; FAILED=1
fi
stop_epipe
expect_log faults "OpenSearch rejected document reject: 400 mapper_parsing_exception" "the rejected document logged"
python3 -I "$HERE/check.py" faults "$WORK/bulk.jsonl" || FAILED=1

echo "== Scenario inode_idx fallback: a cluster where inode_id_unique could not be built"
sql hops -e "ALTER TABLE hdfs_inodes DROP INDEX inode_id_unique"
start_epipe fallback "hopsworks = true" "fs_mutations_tu = 500" "fs_mutations_tu = 5" "fs_mutations_tu = 2"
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
start_epipe backlog "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2" \
  "max_pending_events = 40" "elastic_concurrency = 4" "elastic_addr = 127.0.0.1:$BUSY_PORT,127.0.0.1:$STUB_PORT"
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
# The next scenarios write all 300 files.
sql hops -e "
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled)
WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i + 10 FROM n WHERE i < 1290)
SELECT 4, 4, CONCAT('f', i, '.csv'), i, 2, 2, i, 0, 0, 0, 3, 0 FROM n;"
expect_log backlog "hdfs_metadata_log caught up (start): 630 rows from the log" "the backlog read from the log in passes the room allows"
expect_log backlog "hdfs_metadata_log catches up from the log: the pipeline is full" "events that found no room read from the log"

echo "== Scenario missed: a folder moves while ePipe has no room for the events that say so"
start_epipe missed "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2" "max_pending_events = 40"
sql hops -e "$(insert_log "(4, 75, 5, 74, 74, 'a.txt', 0, 74, 74, 'a.txt')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a file's row consumed, its folder now cached"
# The folder leaves ds and comes back below alice. Its own rows have a higher logical_time than its file's, so the log
# gives them many passes later.
sql hops -e "
START TRANSACTION;
UPDATE hdfs_inodes SET partition_id = 73, parent_id = 73 WHERE id = 74;
$(insert_log "(4, 75, 6, 74, 74, 'a.txt', 1, 74, 74, 'a.txt'), (4, 75, 7, 74, 74, 'a.txt', 0, 74, 74, 'a.txt'), (4, 74, 101, 76, 76, 'sub', 1, 76, 76, 'sub'), (4, 74, 102, 73, 73, 'sub', 0, 73, 73, 'sub')")
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i + 1 FROM n WHERE i < 1299)
SELECT 4, i, 50, -1, -1, '-1', 2, 4, 4, CONCAT('f', i, '.csv') FROM n WHERE i % 10 <> 0;
COMMIT;"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "the move read from the log"
sleep 1
stop_epipe
expect_log missed "hdfs_metadata_log catches up from the log: the pipeline is full" "the events of the move missed"
python3 -I "$HERE/check.py" missed "$WORK/bulk.jsonl" || FAILED=1

echo "== Scenario nothing: more rows with nothing to send than RonDB deletes in one transaction"
for from in 1 10001; do
  sql hops -e "
SET cte_max_recursion_depth = 20000;
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
WITH RECURSIVE n(i) AS (SELECT $from UNION ALL SELECT i + 1 FROM n WHERE i < $((from + 9999)))
SELECT 4, 6, i, 1, 1, 'internal', 10, 4, 4, 'data.csv' FROM n;"
done
start_epipe nothing "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 500" "fs_mutations_tu = 2" \
  "elastic_concurrency = 1" "ewait_time = 10000"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "20,000 rows of one request consumed"
stop_epipe

echo "== Scenario replaced: a change of its schema replaces the log table while ePipe follows it"
start_epipe replaced "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2"
sql hops -e "ALTER TABLE hdfs_metadata_log ALGORITHM = COPY, FORCE"
wait_exit replaced "hdfs_metadata_log was dropped" "ePipe exits when the table it follows is gone"
start_epipe replaced-again "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2"
sql hops -e "$(insert_log "(4, 1001, 100, -1, -1, '-1', 2, 4, 4, 'f1001.csv')")"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "a row of the new table consumed after ePipe started again"
stop_epipe

echo "== Scenario lost: events RonDB drops when ePipe's event buffer is full"
start_epipe lost "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 100" "fs_mutations_tu = 2" \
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
start_epipe restart "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2"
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

echo "== Scenario initial: RonDB initially restarted while ePipe runs, then restored from a backup"
"$RONDB_DIR/bin/ndb_mgm" -c "$CS" -e "START BACKUP 1 WAIT COMPLETED" > "$WORK/logs/backup.out" 2>&1
cp -r "$WORK/ndbd/BACKUP/BACKUP-1" "$WORK/backup-1"
start_epipe initial "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2"
pkill -9 -f "ndbmtd --ndb-connectstring=$CS" || true
sleep 5
"$RONDB_DIR/bin/ndbmtd" --ndb-connectstring="$CS" --ndb-nodeid=1 --initial
"$RONDB_DIR/bin/ndb_waiter" -c "$CS" --timeout=300 >/dev/null
wait_exit initial "the event ePipe defined on it is gone after a cluster failure: RonDB was initially restarted" \
  "ePipe saw the initial restart and exited"
expect_exit initial-empty "RonDB holds no HopsFS file system, while index projects was built from HopsFS block pool $BP2" \
  "ePipe exits on a RonDB that lost its data" "hopsworks = true"
# Unique indexes are rebuilt after the data, as ndb_restore requires.
restore() { "$RONDB_DIR/bin/ndb_restore" -c "$CS" -n 1 -b 1 --backup-path="$WORK/backup-1" "$@" >> "$WORK/logs/restore.out" 2>&1; }
{ restore -m -r --disable-indexes && restore --rebuild-indexes; } || { echo "FAIL ndb_restore, see $WORK/logs/restore.out"; FAILED=1; }
start_epipe restored "hopsworks = true" "fs_mutations_tu = 100" "fs_mutations_tu = 10" "fs_mutations_tu = 2"
sql_retry -e "SET GLOBAL ndb_metadata_sync = ON"
sql_retry hops -e "INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name) VALUES (4, 1003, 300, -1, -1, '-1', 2, 4, 4, 'f1003.csv');"
wait_for "select count(*) from hops.hdfs_metadata_log" 0 "update after the restore consumed"
sleep 1
stop_epipe
expect_log restored "Index projects was built from HopsFS block pool $BP2, which RonDB holds" \
  "ePipe carries on once RonDB is restored from a backup"
python3 -I "$HERE/check.py" initial "$WORK/bulk.jsonl" || FAILED=1

[ "$FAILED" = 0 ] && echo "== ALL PASSED" || echo "== FAILURES, logs in $WORK/logs"
exit $FAILED
