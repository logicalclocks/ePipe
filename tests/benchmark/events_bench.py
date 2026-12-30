#!/usr/bin/env python3
"""File events benchmark driver. Runs in a pod that reaches mysqld and Kafka, with /root/my.cnf (a
[client] section for a user that writes hops.hdfs_event_log) and /certs (the certificate of a Kafka
superuser, or of a member of the topic's project).

ladder, burst and steady write hdfs_event_log rows the way HopsFS writes them for new files under
--path, which a rule has to cover, and read the events back from --topic. An event's latency is the
time from the commit of its row until the consumer here has it. Both clocks are this pod's.

  ladder  one step per offered rate, until ePipe stops keeping up
  burst   N rows as fast as the writers can, then the drain
  steady  one rate, with the longest pause between two events: for stopping an instance meanwhile
  watch   events of a real HopsFS client, each timed from its event_time to its arrival

Every run checks that each event arrives, once, and in order within its file. Results are JSON lines.
"""
import argparse
import concurrent.futures
import datetime
import glob
import json
import threading
import time

import confluent_kafka
import pymysql

# Only placeholders: with a literal among the values PyMySQL sends, and commits, each row by itself.
INSERT = ("INSERT INTO hdfs_event_log (dataset_id, inode_id, logical_time, operation, path, is_dir, size, event_time,"
          " user_name) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)")
OP_CREATED = 0
# Above the ids HopsFS has given out, so that the rows are of no real file.
FIRST_INODE = 10 ** 15
EVENTS_PER_FILE = 3


def connect():
    return pymysql.connect(read_default_file="/root/my.cnf", database="hops", autocommit=True)


def percentiles(values, ps=(50, 90, 99, 100)):
    values = sorted(values)
    if not values:
        return {}
    return {"p%d" % p: round(values[min(int(len(values) * p / 100), len(values) - 1)], 1) for p in ps}


class Consumer(threading.Thread):
    """Reads the topic from its end on, and notes when each event arrived."""

    def __init__(self, args):
        super().__init__(daemon=True)
        self.lock = threading.Lock()
        self.arrived = {}   # (inode, sequence) -> arrival epoch
        self.real = []      # (event, arrival epoch) of the events this driver did not write
        self.duplicates = self.disordered = self.overflows = 0
        self.last = {}
        self.stopped = False
        self.ready = threading.Event()

        def certificate(pattern):
            return glob.glob("/certs/" + pattern)[0]
        self.kafka = confluent_kafka.Consumer({
            "bootstrap.servers": args.brokers, "security.protocol": "ssl",
            "ssl.ca.location": certificate("hops_ca_bundle.pem"),
            "ssl.certificate.location": certificate("*_certificate_bundle.pem"),
            "ssl.key.location": certificate("*_priv.pem"),
            "ssl.endpoint.identification.algorithm": "none",
            "group.id": "events-bench-%d" % time.time(), "enable.auto.commit": False, "fetch.wait.max.ms": 5})
        partitions = self.kafka.list_topics(args.topic, 30).topics[args.topic].partitions
        self.kafka.assign([confluent_kafka.TopicPartition(
            args.topic, p, self.kafka.get_watermark_offsets(confluent_kafka.TopicPartition(args.topic, p), 30)[1])
            for p in partitions])

    def run(self):
        self.ready.set()
        while not self.stopped:
            for message in self.kafka.consume(5000, 0.02):
                if message.error():
                    print(json.dumps({"kafka": str(message.error())}), flush=True)
                    continue
                now = time.time()
                event = json.loads(message.value())
                if event["type"] == "overflow":
                    self.overflows += 1
                    continue
                key = (event["inode"], event["sequence"])
                with self.lock:
                    if event["inode"] < FIRST_INODE:
                        self.real.append((event, now))
                    if key in self.arrived:
                        self.duplicates += 1
                        continue
                    self.arrived[key] = now
                    if self.last.get(key[0], -1) > key[1]:
                        self.disordered += 1
                    self.last[key[0]] = max(key[1], self.last.get(key[0], -1))
        self.kafka.close()


class Writer:
    """Writes EVENTS_PER_FILE events for each file, all from one thread, so that the order within a file shows."""

    def __init__(self, args):
        self.args = args
        # Per thread, far enough apart that they never write the same file.
        start = int(time.time() * 1000) * 1000
        self.next = [(start + share * 10 ** 8) * EVENTS_PER_FILE for share in range(args.writers)]
        self.lock = threading.Lock()
        self.written = {}   # (inode, sequence) -> commit epoch

    def rows(self, share, n):
        first, self.next[share] = self.next[share], self.next[share] + n
        now = int(time.time() * 1000)
        return [(self.args.dataset_inode, FIRST_INODE + i // EVENTS_PER_FILE, i % EVENTS_PER_FILE + 1, OP_CREATED,
                 "%s/f%d.csv" % (self.args.path, i // EVENTS_PER_FILE), 0, 0, now, "bench__user")
                for i in range(first, first + n)]

    def write(self, share, cursor, n):
        rows = self.rows(share, n)
        cursor.executemany(INSERT, rows)
        now = time.time()
        with self.lock:
            self.written.update({(row[1], row[2]): now for row in rows})

    def rate(self, rate, seconds, writers):
        """Writes for some seconds. Each writer takes the rows of its share that are due, every 10 ms."""
        def run(share):
            cursor = connect().cursor()
            start, done = time.time(), 0
            while time.time() < start + seconds:
                due = int((time.time() - start) * rate / writers) - done
                if due > 0:
                    self.write(share, cursor, min(due, 1000))
                    done += min(due, 1000)
                else:
                    time.sleep(0.01)
        run_all(run, writers)

    def burst(self, n, writers, chunk):
        def run(share):
            cursor = connect().cursor()
            left = n // writers + (share < n % writers)
            while left > 0:
                self.write(share, cursor, min(left, chunk))
                left -= min(left, chunk)
        run_all(run, writers)


def run_all(target, n):
    """Runs target(0) to target(n - 1) at once, and raises what any of them raised."""
    with concurrent.futures.ThreadPoolExecutor(n) as pool:
        list(pool.map(target, range(n)))


def wait_for(consumer, written, timeout):
    end = time.time() + timeout
    while time.time() < end:
        with consumer.lock:
            missing = len(written.keys() - consumer.arrived.keys())
        if missing == 0:
            return 0
        time.sleep(0.2)
    return missing


def report(consumer, written, missing, extra, warmup=0.0):
    with consumer.lock:
        arrived = {key: consumer.arrived[key] for key in written if key in consumer.arrived}
    first = min(written.values())
    pairs = [(written[key], when) for key, when in arrived.items() if written[key] >= first + warmup]
    if not pairs:
        print(json.dumps({**extra, "rows": len(written), "missing": missing}), flush=True)
        return 0
    times = sorted(when for _, when in pairs)
    gap, at = max(((b - a, a) for a, b in zip(times, times[1:])), default=(0, first))
    writing = max(written.values()) - first
    result = {**extra, "rows": len(written), "written_per_s": round(len(written) / max(writing, 0.001)),
              "arrived_per_s": round(len(pairs) / max(times[-1] - times[0], 0.001)),
              "latency_ms": percentiles([(when - commit) * 1000 for commit, when in pairs]),
              "longest_pause_s": round(gap, 2), "drained_s": round(times[-1] - max(written.values()), 2),
              "missing": missing, "duplicates": consumer.duplicates, "disordered": consumer.disordered,
              "overflows": consumer.overflows, "pause_at": time.strftime("%H:%M:%S", time.gmtime(at))}
    print(json.dumps(result), flush=True)
    return result["drained_s"]


def positive(text):
    number = int(text)
    if number < 1:
        raise argparse.ArgumentTypeError(f"{text} is not 1 or more")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=["ladder", "burst", "steady", "watch"])
    parser.add_argument("--topic", required=True)
    parser.add_argument("--brokers", default="broker.kafka.service.consul:9092")
    parser.add_argument("--dataset-inode", type=int, help="inode of the dataset's directory")
    parser.add_argument("--path", help="directory a rule covers, /Projects/...")
    parser.add_argument("--rates", default="10,100,1000,2000,5000,10000")
    parser.add_argument("--rate", type=int, default=200)
    parser.add_argument("--seconds", type=float, default=15)
    parser.add_argument("--rows", type=positive, default=100000)
    parser.add_argument("--writers", type=positive, default=4)
    parser.add_argument("--chunk", type=positive, default=1000)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--no-wait", action="store_true", help="burst: leave the rows for ePipe to find")
    args = parser.parse_args()

    writer = Writer(args)
    if args.mode == "burst" and args.no_wait:
        start = time.time()
        writer.burst(args.rows, args.writers, args.chunk)
        print(json.dumps({"written": len(writer.written), "seconds": round(time.time() - start, 1)}), flush=True)
        return
    consumer = Consumer(args)
    consumer.start()
    consumer.ready.wait()
    print(json.dumps({"ready": True}), flush=True)
    if args.mode == "ladder":
        for rate in [int(r) for r in args.rates.split(",")]:
            writer.written = {}
            writer.rate(rate, args.seconds, args.writers)
            missing = wait_for(consumer, writer.written, args.timeout)
            drained = report(consumer, writer.written, missing, {"offered_per_s": rate}, warmup=1)
            if missing or drained > 5:
                break
    elif args.mode == "burst":
        writer.burst(args.rows, args.writers, args.chunk)
        report(consumer, writer.written, wait_for(consumer, writer.written, args.timeout), {"burst": args.rows})
    elif args.mode == "steady":
        writer.rate(args.rate, args.seconds, args.writers)
        report(consumer, writer.written, wait_for(consumer, writer.written, args.timeout), {"steady": args.rate})
    else:
        time.sleep(args.seconds)
        with consumer.lock:
            real = list(consumer.real)
        by_type = {}
        for event, _ in real:
            by_type[event["type"]] = by_type.get(event["type"], 0) + 1
        arrivals = [arrival for _, arrival in real]
        latency = [(arrival - datetime.datetime.fromisoformat(event["time"]).timestamp()) * 1000
                   for event, arrival in real]
        print(json.dumps({"events": len(real), "types": by_type, "duplicates": consumer.duplicates,
                          "disordered": consumer.disordered, "overflows": consumer.overflows,
                          "per_s": round(len(real) / max(max(arrivals, default=1) - min(arrivals, default=0), 0.001)),
                          "latency_ms": percentiles(latency), "first": real[0][0] if real else None}), flush=True)
    consumer.stopped = True
    consumer.join(10)


if __name__ == "__main__":
    main()
