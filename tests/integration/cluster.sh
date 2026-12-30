# A throwaway single-node RonDB cluster with the schemas of HopsFS and Hopsworks, and helpers for scenarios with several
# instances of ePipe, for the tests to source.
# See README.md for the inputs.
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
CS=127.0.0.1:$MGM_PORT
EPIPE_LIBS=$RONDB_DIR/lib${KAFKA_LIB_DIR:+:$KAFKA_LIB_DIR}

rm -rf "$WORK"
mkdir -p "$WORK"/{mgmd,ndbd,mysqld,logs}

sql() { "$RONDB_DIR/bin/mysql" -uroot -h127.0.0.1 -P"$MYSQL_PORT" "$@"; }

start_cluster() {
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
HeartbeatIntervalDbApi=${API_HEARTBEAT:-5000}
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
  sql hopsworks < "$(dirname "$HOPSWORKS_DDL")"/V*_file_events.sql > /dev/null
  sql < "$HERE/seed.sql"
}

stop_cluster() {
  [ -f "$WORK/mysqld/mysqld.pid" ] && kill "$(cat "$WORK/mysqld/mysqld.pid")" 2>/dev/null || true
  sleep 3
  "$RONDB_DIR/bin/ndb_mgm" -c "$CS" -e shutdown >/dev/null 2>&1 || true
}

FAILED=0
# The processes of the instances, by name.
declare -A PIDS=()

pass() { echo "PASS $1"; }
fail() { echo "FAIL $1"; FAILED=1; }
check() { local what=$1; shift; if "$@"; then pass "$what"; else fail "$what"; fi; }
# Not the time of day, which can be set while the test runs.
now_ms() { local up; read -r up _ < /proc/uptime; echo "${up/./}0"; }

signal() { kill -"$2" "${PIDS[$1]}"; }
# Waits for an instance that was told to stop, and gives its exit code.
gone() {
  local rc=0
  wait "${PIDS[$1]}" 2>/dev/null || rc=$?
  unset "PIDS[$1]"
  echo "$rc" > "$WORK/exit-$1"
}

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
