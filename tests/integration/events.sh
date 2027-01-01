#!/bin/bash
# End-to-end test of the service that publishes file events, against a throwaway single-node RonDB cluster and Kafka in
# docker. See README.md for the inputs. With 1 or 2 as its argument it runs that half of the scenarios, and with 3 those
# for which the cluster has three data nodes.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${PORT:-43186}
PART=${1:-all}
API_HEARTBEAT=1500
[ "$PART" != 3 ] || NODES=3
source "$HERE/cluster.sh"
KAFKA_PORT=$((PORT + 8))
KAFKA=epipe-test-kafka-$PORT
RECORDS=$WORK/records.tsv
STUB_PID=""
WRITER_PID=""

cleanup() {
  [ -n "$WRITER_PID" ] && kill "$WRITER_PID" 2>/dev/null || true
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
  [ -n "$STUB_PID" ] && kill "$STUB_PID" 2>/dev/null || true
  docker rm -f "$KAFKA" >/dev/null 2>&1 || true
  stop_cluster
}
trap cleanup EXIT

kafka_topics() { docker exec "$KAFKA" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:$KAFKA_PORT" "$@"; }
create_topic() { kafka_topics --create --topic "$1" --partitions "$2" > /dev/null; }

start_kafka() {
  docker run -d --name "$KAFKA" --network host --memory 1g \
    -e KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS="PLAINTEXT://127.0.0.1:$KAFKA_PORT,CONTROLLER://127.0.0.1:$((KAFKA_PORT + 1))" \
    -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://127.0.0.1:$KAFKA_PORT" -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@127.0.0.1:$((KAFKA_PORT + 1))" \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    apache/kafka:4.1.0 > /dev/null
  for _ in $(seq 1 30); do kafka_topics --list > /dev/null 2>&1 && break; sleep 1; done
}

# Appends every record of the topics to $RECORDS, as partition, key and value.
read_topics() {
  : > "$RECORDS"
  docker exec "$KAFKA" /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "127.0.0.1:$KAFKA_PORT" \
    --include 'events-.*' --from-beginning --consumer-property metadata.max.age.ms=1000 \
    --property print.partition=true --property print.key=true >> "$RECORDS" 2> "$WORK/logs/consumer.err" &
  for topic in "$@"; do
    echo "{\"probe\": \"$topic\"}" | docker exec -i "$KAFKA" /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server "127.0.0.1:$KAFKA_PORT" --topic "$topic"
    within 30000 "the test reads topic $topic" grep -q "\"probe\": \"$topic\"" "$RECORDS"
  done
}

metrics_port() { echo $((PORT + 4 + $(printf '%d' "'${1:0:1}") - $(printf '%d' "'a") + ${#1} * 2 - 2)); }

# An instance is named after its pod, a or b, with an s behind it for the process that does search.
start() {
  local name=$1 service=events
  [ "${#name}" = 1 ] || service=search
  mkdir -p "$WORK/logs/$name"
  cat > "$WORK/$name.ini" <<EOF
connection = $CS
database = hops
meta_database = hopsworks
service = $service
poll_maxTimeToWait = 100
log_level = 2
log_dir = $WORK/logs/$name
instance = ${name:0:1}
balance_time = 5000
kafka_brokers = 127.0.0.1:$KAFKA_PORT
elastic_addr = 127.0.0.1:$STUB_PORT
username = $name
password = x
hopsworks = true
fs_mutations_tu = 50
fs_mutations_tu = 20
fs_mutations_tu = 2
stats = true
metricsServer = 127.0.0.1:$(metrics_port "$name")
max_pending_events = ${MAX_PENDING:-20000}
EOF
  LD_LIBRARY_PATH="$EPIPE_LIBS" "$EPIPE" -c "$WORK/$name.ini" >> "$WORK/logs/$name.out" 2>&1 &
  PIDS[$name]=$!
}

metrics() { curl -s -m 1 "http://127.0.0.1:$(metrics_port "$1")/metrics" 2>/dev/null; }
metric() { metrics "$1" | sed -n "s/^$2\({.*}\)\? //p"; }
active() { [ "$(metric "$1" epipe_active)" = 1 ]; }
candidate_ready() { [ "$(metric "$1" epipe_candidate_ready)" = 1 ]; }
log_rows() { sql -N -e "select count(*) from hops.hdfs_event_log ${1:-}" 2>/dev/null; }
log_empty() { [ "$(log_rows)" = 0 ]; }
node_is() { "$RONDB_DIR/bin/ndb_mgm" -c "$CS" -e "$1 status" | grep -q "$2"; }
changes() { sql -N hops -e "select count(*) from test_written"; }
# Passes when the writer's changes still arrive in RonDB.
still_written() {
  local before; before=$(changes)
  sleep 1
  [ "$(changes)" -gt "$before" ]
}
no_events_left() { [ "$(log_rows 'where operation <> 6')" = 0 ]; }
no_event_of_other() { [ "$(log_rows 'where dataset_id = 40')" = 0 ]; }
overflows() { grep -c '"type":"overflow"' "$RECORDS" || true; }
overflows_are() { [ "$(overflows)" = "$1" ]; }
# Both instances may note one, so a partition can have more than one.
partitions_with_overflow_are() {
  [ "$(grep '"type":"overflow"' "$RECORDS" | sed -E 's/^Partition:([0-9]+).*"project":"([^"]*)".*/\1 \2/' | sort -u | wc -l)" = "$1" ]
}
records_are() { [ "$(wc -l < "$RECORDS")" = "$1" ]; }

event() {
  echo "INSERT INTO hdfs_event_log (dataset_id, inode_id, logical_time, operation, path, old_path, old_dataset_id, is_dir, size, event_time, user_name) VALUES ($1);"
}

# Changes one of 100 files every few ms, and keeps the numbers of the events in the same transaction.
write_changes() {
  local n=$1
  while :; do
    n=$((n + 1))
    echo "START TRANSACTION; INSERT INTO test_written VALUES ($((2000 + n % 100)), $n);"
    event "4, $((2000 + n % 100)), $n, 1, '/Projects/demo/ds/w$((n % 100))', NULL, NULL, 0, $n, UNIX_TIMESTAMP(NOW(3)) * 1000, 'demo__meb10000'"
    echo "COMMIT; DO SLEEP(0.002);"
  done
}
WRITTEN=0
start_writer() {
  WRITTEN=$((WRITTEN + 1000000))
  write_changes "$WRITTEN" 2>/dev/null | "$RONDB_DIR/bin/mysql" -uroot -h127.0.0.1 -P"$MYSQL_PORT" --force hops \
    > /dev/null 2> "$WORK/logs/writer.err" &
  WRITER_PID=$!
}
stop_writer() {
  kill "$WRITER_PID" 2>/dev/null || true
  wait "$WRITER_PID" 2>/dev/null || true
  WRITER_PID=""
}

scenario() {
  echo "== Scenario $1"
  : > "$RECORDS"
  sql hops -e "delete from test_written"
}
# Stops the writer, waits until the log is empty, and compares the events in Kafka with the changes.
settle() {
  stop_writer
  within "${SETTLE_MS:-20000}" "every event published" log_empty
  sleep 1
  sql -N hops -e "select inode, seq from test_written" > "$WORK/written.tsv"
  python3 -I "$HERE/events_check.py" stream "$RECORDS" "$WORK/written.tsv" "$@" || FAILED=1
}

start_kafka &
start_cluster
sql hops -e "create table test_written (inode bigint, seq int, primary key (inode, seq)) engine = ndbcluster"
sql hopsworks -e "
INSERT INTO project (id, projectname, username, namespace) VALUES (120, 'other', 'admin@hopsworks.ai', 'other');
INSERT INTO dataset (id, inode_name, projectId, public_ds, searchable, dstype) VALUES (2001, 'theirs', 120, 0, 1, 0);
INSERT INTO fs_event_rule (project_id, dataset_id, dataset_inode_id, name, path, suffix, events, topic) VALUES
  (119, 1001, 4, 'all', '/Projects/demo/ds', NULL, 'created,modified,deleted,moved_from,moved_to,attributes,tagged', 'events-demo'),
  (119, 1001, 4, 'csv-in', '/Projects/demo/ds/in', '.csv', 'created,moved_to', 'events-demo'),
  (120, 2001, 40, 'theirs', '/Projects/other/theirs', NULL, 'created,moved_to', 'events-other');"
wait %1
create_topic events-demo 3 &
create_topic events-other 2 &
wait %1 %2
read_topics events-demo events-other

if [ "$PART" = 1 ] || [ "$PART" = all ]; then
scenario "types: each kind of change, and which rules it matches"
at=1767087175120
{
  echo "START TRANSACTION;"
  event "4, 100, 1, 0, '/Projects/demo/ds/in/a.csv', NULL, NULL, 0, 10, $at, 'demo__meb10000'"
  event "4, 101, 1, 0, '/Projects/demo/ds/in/b.txt', NULL, NULL, 0, 10, $at, NULL"
  event "4, 102, 1, 0, '/Projects/demo/ds/in/sub.csv', NULL, NULL, 1, 0, $at, NULL"
  event "4, 104, 1, 0, '/Projects/demo/ds/in2/c.csv', NULL, NULL, 0, 10, $at, NULL"
  event "4, 105, 1, 0, CONVERT(_utf8mb4 X'2F50726F6A656374732F64656D6F2F64732F696E2F636166C3A92E637376' USING latin1), NULL, NULL, 0, 10, $at, NULL"
  event "4, 100, 2, 1, '/Projects/demo/ds/in/a.csv', NULL, NULL, 0, 20, $at, NULL"
  event "4, 100, 3, 4, '/Projects/demo/ds/in/a.csv', NULL, NULL, 0, 20, $at, NULL"
  event "4, 100, 4, 5, '/Projects/demo/ds/in/a.csv', NULL, NULL, 0, 20, $at, NULL"
  event "4, 100, 6, 3, '/Projects/demo/ds/out/a.csv', '/Projects/demo/ds/in/a.csv', 4, 0, 20, $at, NULL"
  echo "COMMIT;"
  event "4, 100, 8, 3, '/Projects/demo/ds/in/a.csv', '/Projects/demo/ds/out/a.csv', 4, 0, 20, $at, NULL"
  event "40, 101, 3, 3, '/Projects/other/theirs/b.txt', '/Projects/demo/ds/in/b.txt', 4, 0, 10, $at, NULL"
  event "4, 102, 3, 3, '/Projects/demo/ds/x', '/Projects/demo/ds/in/sub.csv', 4, 1, 0, $at, NULL"
  event "4, 103, 2, 3, '/Projects/demo/ds/gone', '/Projects/demo/ds/in', 4, 1, 0, $at, NULL"
  event "4, 103, 4, 3, '/Projects/demo/ds/in', '/Projects/demo/ds/gone', 4, 1, 0, $at, NULL"
  event "4, 106, 2, 3, '', '/Projects/demo/ds/in/f', 4, 0, 1, $at, NULL"
  event "4, 107, 2, 3, '/Projects/demo/ds/f', NULL, NULL, 0, 1, $at, NULL"
  event "4, 100, 9, 2, '/Projects/demo/ds/in/a.csv', NULL, NULL, 0, 20, $at, NULL"
  event "40, 200, 1, 2, '/Projects/other/theirs/z', NULL, NULL, 0, 20, $at, NULL"
  event "50, 201, 1, 0, '/Projects/none/ds/z', NULL, NULL, 0, 20, $at, NULL"
  # An upload's directory and chunks, and names that look alike.
  event "4, 108, 1, 0, '/Projects/demo/ds/in/u.csv.temp', NULL, NULL, 1, 0, $at, NULL"
  event "4, 109, 1, 0, '/Projects/demo/ds/in/u.csv.temp/12', NULL, NULL, 0, 5, $at, NULL"
  event "4, 108, 3, 2, '/Projects/demo/ds/in/u.csv.temp', NULL, NULL, 1, 0, $at, NULL"
  event "4, 110, 1, 0, '/Projects/demo/ds/in/u.csv.temp/1a', NULL, NULL, 0, 5, $at, NULL"
  event "4, 110, 2, 0, '/Projects/demo/ds/in/v.temp', NULL, NULL, 0, 5, $at, NULL"
  event "4, 111, 2, 3, '/Projects/demo/ds/in/w.temp', NULL, NULL, 1, 0, $at, NULL"
} | sql hops
start a
within 8000 "the only instance is active" active a
within 10000 "every row dealt with" log_empty
sleep 1
python3 -I "$HERE/events_check.py" types "$RECORDS" || FAILED=1
check "the metrics count them" [ "$(metric a epipe_events_published_total)" = 26 ]
check "nothing is pending" [ "$(metric a epipe_events_pending_log_rows)" = 0 ]

scenario "rule: a change made after its rule is stored is published, one made after the rule is gone is not"
sql hopsworks -e "INSERT INTO fs_event_rule (project_id, dataset_id, dataset_inode_id, name, path, events, topic) VALUES
  (120, 2001, 40, 'deleted', '/Projects/other/theirs', 'deleted', 'events-other')"
event "40, 200, 2, 2, '/Projects/other/theirs/z', NULL, NULL, 0, 20, 0, NULL" | sql hops
within 5000 "its event is published" grep -q '"id":"200-2","type":"deleted".*"rules":\["deleted"\]' "$RECORDS"
sql hopsworks -e "DELETE FROM fs_event_rule WHERE name = 'deleted'"
event "40, 200, 3, 2, '/Projects/other/theirs/z', NULL, NULL, 0, 20, 0, NULL" | sql hops
within 5000 "the row without a rule is deleted" log_empty
sleep 0.5
check "without an event" records_are 1

scenario "overflow: changes that HopsFS left out"
overflow() { event "$1, 0, 0, 6, '', NULL, NULL, 0, 0, 0, NULL" | sql hops; }
overflow 4
within 5000 "each partition of the topic gets one" overflows_are 3
within 5000 "the row is gone" log_empty
check "it names the rules of the dataset" [ "$(grep -c '"type":"overflow","project":"demo","dataset":"ds".*"rules":\["all","csv-in"\]' "$RECORDS")" = 3 ]
overflow 50
within 5000 "one of a dataset without rules goes without an event" log_empty

scenario "refused: a topic is deleted, and comes back"
kafka_topics --delete --topic events-demo
sleep 2
event "4, 300, 1, 0, '/Projects/demo/ds/a', NULL, NULL, 0, 1, 0, NULL" | sql hops
event "40, 301, 1, 0, '/Projects/other/theirs/a', NULL, NULL, 0, 1, 0, NULL" | sql hops
within 5000 "the other topic gets its event" no_event_of_other
within 45000 "the event without a topic makes way" no_events_left
check "for an overflow" [ "$(log_rows 'where operation = 6 and dataset_id = 4')" = 1 ]
check "ePipe did not create the topic" [ -z "$(kafka_topics --list | grep events-demo)" ]
event "4, 300, 2, 1, '/Projects/demo/ds/a', NULL, NULL, 0, 1, 0, NULL" | sql hops
within 5000 "the next one does so at once" no_events_left
create_topic events-demo 3
within 25000 "the topic's readers are told" overflows_are 3
event "4, 300, 3, 1, '/Projects/demo/ds/a', NULL, NULL, 0, 1, 0, NULL" | sql hops
within 5000 "and get the events from then on" grep -q '"id":"300-3"' "$RECORDS"
within 5000 "nothing is left" log_empty

scenario "kafka: it does not answer for 20 s while files change"
start_writer
sleep 1
docker pause "$KAFKA" > /dev/null
sleep 20
check "the rows wait" [ "$(log_rows)" -gt 1000 ]
check "a metric tells for how long" [ "$(metric a epipe_events_oldest_pending_seconds | cut -d. -f1)" -ge 17 ]
docker unpause "$KAFKA" > /dev/null
sleep 2
settle
signal a KILL; gone a
fi

if [ "$PART" = 2 ] || [ "$PART" = all ]; then
start a
within 8000 "an instance is active" active a
start b
scenario "takeover: the active instance is killed, the next stopped"
start_writer
within 10000 "a candidate is ready" candidate_ready a
signal a KILL; gone a
within 15000 "the other took over" active b
start a
within 10000 "a candidate is ready" candidate_ready b
sleep 1
signal b TERM
within 8000 "the candidate is active" active a
gone b
settle

scenario "handover: an instance that is stopped waits for Kafka's answers"
start b
start_writer
within 10000 "a candidate is ready" candidate_ready a
sleep 1
signal a TERM
within 8000 "the candidate is active" active b
gone a
settle no-repeats

scenario "frozen: an instance wakes up after another has taken over"
start a
start_writer
within 10000 "a candidate is ready" candidate_ready b
signal b STOP
within 18000 "the other took over" active a
sleep 1
signal b CONT
gone b
check "it exited" [ "$(cat "$WORK/exit-b")" = 1 ]
settle

scenario "rondb: all data nodes fail while files change"
start b
start_writer
within 10000 "a candidate is ready" candidate_ready a
sleep 1
pkill -9 -f "ndbmtd --ndb-connectstring=$CS" || true
sleep 5
start_node 1
wait_for_nodes
# As Kubernetes does with a container that exits.
( for _ in $(seq 1 60); do kill -0 "${PIDS[a]}" 2>/dev/null || exit 0; sleep 0.5; done; exit 1 ) || true
check "the active instance exits, to start with an empty memory" bash -c "! kill -0 ${PIDS[a]} 2>/dev/null"
gone a
start a
within 30000 "the readers of both topics are told" partitions_with_overflow_are 5
sleep 2
settle overflow
signal b KILL; gone b
signal a KILL; gone a

scenario "shared: two pods do the work of both services"
python3 -I "$HERE/bulk_stub.py" "$STUB_PORT" "$WORK/bulk.jsonl" "$WORK/index.jsonl" 2>"$WORK/logs/stub.err" &
STUB_PID=$!
start as
start a
within 15000 "the first pod does search" active as
within 15000 "and events" active a
start bs
start b
start_writer
within 25000 "events moves to the second pod" active b
gone a
check "without an error" [ "$(cat "$WORK/exit-a")" = 0 ]
start a
sleep 12
check "and stays there" active b
check "while the first keeps search" active as
signal as KILL; signal a KILL; gone as; gone a
within 18000 "the second pod does both when the first is gone" active bs
check "events as before" active b
settle
fi

if [ "$PART" = 3 ]; then
# Longer than ePipe takes to notice that events are missing or that none come.
SETTLE_MS=130000
start a
within 8000 "the only instance is active" active a

scenario "killed: one data node of three fails while files change"
start_writer
sleep 2
check "changes before the failure" still_written
pkill -9 -f "ndbmtd --ndb-connectstring=$CS --ndb-nodeid=3" || true
within 15000 "the node is gone" node_is 3 "not connected"
sleep 4
check "changes after the failure" still_written
settle late

scenario "stopped: another one stops while the first is down"
start_writer
sleep 2
check "changes before the stop" still_written
"$RONDB_DIR/bin/ndb_mgm" -c "$CS" -e "2 stop" > /dev/null
check "both nodes are gone" eval 'node_is 2 "not connected" && node_is 3 "not connected"'
sleep 2
check "changes after the stop" still_written
settle late

scenario "back: both start again, and take back what they send"
start_writer
start_node 2
start_node 3
wait_for_nodes
check "both nodes are back" eval 'node_is 2 started && node_is 3 started'
sleep 1
check "changes after the start" still_written
settle late

scenario "rolling: each stops and starts again while the others run"
start_writer
for node in 1 2 3; do
  "$RONDB_DIR/bin/ndb_mgm" -c "$CS" -e "$node stop" > /dev/null
  check "node $node is gone" node_is "$node" "not connected"
  check "changes without it" still_written
  start_node "$node"
  wait_for_nodes
done
settle late
check "the instance ran all the time" active a
signal a KILL; gone a
fi

[ "$FAILED" = 0 ] && echo "== ALL PASSED" || echo "== FAILURES, logs in $WORK/logs"
exit $FAILED
