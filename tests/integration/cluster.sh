# A throwaway single-node RonDB cluster with the schemas of HopsFS and Hopsworks, for run.sh and lease.sh to source.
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
