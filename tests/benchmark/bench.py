#!/usr/bin/env python3
"""ePipe benchmark driver. Runs in a pod that reaches mysqld and OpenSearch, with
/root/my.cnf (a [client] section for a user that writes hops.hdfs_metadata_log) and
/root/os.auth (user:password of an OpenSearch user that reads and deletes in the projects index).

ladder and burst write hdfs_metadata_log rows the way HopsFS writes them for a file event
(pk1/pk2/pk3 -1/-1/'-1' and the inode's primary key) for the files under --dir-inode. Each row is
timed from its commit until ePipe deletes it, which ePipe does once the bulk request carrying the
row's document has succeeded. logical_time holds the milliseconds since the start of the UTC
week, so the poller can tell the rows of one write apart; HopsFS's own logical times are small
per-inode counters and stay below it.

  ladder  one step per offered rate, until ePipe stops keeping up
  burst   N rows as fast as possible, then the drain
  watch   rows a real HopsFS client writes in a dataset, each timed from first sight to deletion

A probe deletes a file's document, writes the row and times until a search finds the document:
the latency a user sees. Results are JSON lines on stdout.
"""
import argparse
import base64
import datetime
import json
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request

import pymysql

INSERT = ("INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation,"
          " inode_partition_id, inode_parent_id, inode_name) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)")
OP_ADD = 0


def connect():
    return pymysql.connect(read_default_file="/root/my.cnf", database="hops", autocommit=True)


class Cursor:
    """A cursor that reconnects after an error, so a run outlives a RonDB outage."""

    def __init__(self):
        self.cur = None
        self.errors = 0

    def run(self, fn):
        """fn(cursor); returns False, after a pause, when the statement failed."""
        try:
            if self.cur is None:
                self.cur = connect().cursor()
            fn(self.cur)
            return True
        except pymysql.err.MySQLError as e:
            self.errors += 1
            if self.errors == 1 or self.errors % 50 == 0:
                print("statement failed (%d so far): %s" % (self.errors, e), file=sys.stderr, flush=True)
            self.cur = None
            time.sleep(0.5)
            return False


def week_start_ms():
    now = datetime.datetime.now(datetime.timezone.utc)
    start = (now - datetime.timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    return int(start.timestamp() * 1000)


BASE_MS = week_start_ms()


class Clock:
    """Strictly increasing logical times, so two writes never share one."""

    def __init__(self):
        self.last = 0
        self.lock = threading.Lock()

    def next(self):
        with self.lock:
            self.last = max(int(time.time() * 1000) - BASE_MS, self.last + 1)
            return self.last


def percentiles(samples, ps=(50, 90, 95, 99, 100)):
    """samples: (latency_ms, count) pairs."""
    samples = sorted(samples)
    total = sum(c for _, c in samples)
    if not total:
        return {}
    out, seen, i = {}, 0, 0
    for p in ps:
        rank = total * p / 100.0
        while i < len(samples) and seen + samples[i][1] < rank:
            seen += samples[i][1]
            i += 1
        out["p%d" % p] = round(samples[min(i, len(samples) - 1)][0])
    out["mean"] = round(sum(l * c for l, c in samples) / total)
    return out


class Ledger:
    """Rows written per logical time, and the deletions the poller has seen of them."""

    def __init__(self):
        self.lock = threading.Lock()
        self.ticks = {}       # logical time -> [rows, commit epoch, rows left, last poll epoch, tag]
        self.inserted = []    # (commit epoch, rows, tag)
        self.deleted = []     # (deletion epoch, latency ms, rows, tag, commit epoch)
        self.pending_log = []  # (poll epoch, rows left)

    def add(self, logical, rows, commit, tag):
        with self.lock:
            self.ticks[logical] = [rows, commit, rows, commit, tag]
            self.inserted.append((commit, rows, tag))

    def observe(self, poll_start, counts):
        with self.lock:
            done = []
            for logical, tick in self.ticks.items():
                rows, commit, left, last, tag = tick
                if commit >= poll_start:
                    continue
                now_left = counts.get(logical, 0)
                if now_left < left:
                    # Deleted between the previous poll and this one: the midpoint, within half a poll.
                    when = (last + poll_start) / 2
                    self.deleted.append((when, (when - commit) * 1000, left - now_left, tag, commit))
                    tick[2] = now_left
                tick[3] = poll_start
                if tick[2] == 0:
                    done.append(logical)
            for logical in done:
                del self.ticks[logical]
            self.pending_log.append((poll_start, sum(t[2] for t in self.ticks.values())))

    def left(self, tag=None):
        with self.lock:
            return sum(t[2] for t in self.ticks.values() if tag is None or t[4] == tag)


class Poller(threading.Thread):
    def __init__(self, ledger, min_logical, interval):
        super().__init__(daemon=True)
        self.ledger, self.min_logical, self.interval = ledger, min_logical, interval
        self.stopped = threading.Event()
        self.poll_ms = []

    def run(self):
        db = Cursor()
        while not self.stopped.is_set():
            t0 = time.time()
            counts = {}

            def query(cur):
                cur.execute("SELECT logical_time, COUNT(*) FROM hdfs_metadata_log WHERE logical_time >= %s"
                            " GROUP BY logical_time", (self.min_logical,))
                counts.update(cur.fetchall())
            if not db.run(query):
                continue
            self.ledger.observe(t0, counts)
            self.poll_ms.append((time.time() - t0) * 1000)
            rest = self.interval - (time.time() - t0)
            if rest > 0:
                time.sleep(rest)


class Files:
    """The files under one directory, handed out round robin; the last `reserved` go to probes."""

    def __init__(self, cur, dir_inode, dataset, reserved):
        cur.execute("SELECT id, partition_id, parent_id, name FROM hdfs_inodes WHERE parent_id = %s ORDER BY id",
                    (dir_inode,))
        rows = cur.fetchall()
        if len(rows) <= reserved:
            sys.exit("only %d files under inode %d" % (len(rows), dir_inode))
        self.load, self.probes = rows[:len(rows) - reserved], rows[len(rows) - reserved:]
        self.dataset = dataset
        self.next = 0

    def rows(self, n, logical, files=None):
        files = files or self.load
        if n > len(files):
            raise ValueError("one write may name each file once: %d > %d" % (n, len(files)))
        out = []
        for _ in range(n):
            inode, partition, parent, name = files[self.next % len(files)]
            self.next += 1
            out.append((self.dataset, inode, logical, -1, -1, "-1", OP_ADD, partition, parent, name))
        return out


class OpenSearch:
    def __init__(self, url):
        self.url = url
        with open("/root/os.auth", "rb") as f:
            self.auth = "Basic " + base64.b64encode(f.read().strip()).decode()
        self.ctx = ssl._create_unverified_context()

    def req(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(self.url + path, data=data, method=method,
                                         headers={"Authorization": self.auth, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, context=self.ctx, timeout=30) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as e:
            return json.load(e)


class Prober(threading.Thread):
    """Every `every` seconds: drop one probe file's document, write its row, time until search finds it."""

    def __init__(self, files, clock, ledger, opensearch, every):
        super().__init__(daemon=True)
        self.files, self.clock, self.ledger, self.os, self.every = files, clock, ledger, opensearch, every
        self.stopped = threading.Event()
        self.results = []  # (tag, search latency ms)
        self.tag = None
        self.i = 0

    def probe(self, cur, tag):
        inode, partition, parent, name = self.files.probes[self.i % len(self.files.probes)]
        self.i += 1
        self.os.req("DELETE", "/projects/_doc/%d?refresh=true" % inode)
        logical = self.clock.next()
        cur.execute(INSERT, (self.files.dataset, inode, logical, -1, -1, "-1", OP_ADD, partition, parent, name))
        commit = time.time()
        self.ledger.add(logical, 1, commit, "probe:" + tag)
        query = {"query": {"ids": {"values": [str(inode)]}}, "size": 0}
        while time.time() - commit < 120:
            if self.os.req("POST", "/projects/_search", query)["hits"]["total"]["value"]:
                self.results.append((tag, (time.time() - commit) * 1000))
                return
            time.sleep(0.05)
        self.results.append((tag, None))

    def run(self):
        cur = connect().cursor()
        while not self.stopped.wait(self.every):
            if self.tag:
                self.probe(cur, self.tag)


def scrape(url):
    if not url:
        return {}
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            text = resp.read().decode()
    except Exception as e:  # metrics are a side channel: a failed scrape is reported, not fatal
        return {"error": str(e)}
    wanted = ("event_queue_length", "avg_elastic_bulk_req_time_milliseconds{scope=\"last_minute\"}",
              "avg_total_time_per_event_milliseconds{scope=\"last_minute\"}",
              "avg_ndb_processing_time_milliseconds{scope=\"last_minute\"}",
              "num_processed_events{scope=\"last_minute\"}", "num_processed_batches{scope=\"last_minute\"}")
    out = {}
    for line in text.splitlines():
        key, _, value = line.rpartition(" ")
        key = key.replace("epipe_fs_", "")
        if key in wanted:
            out[key.split("{")[0]] = float(value)
    return out


def emit(obj):
    print(json.dumps(obj), flush=True)


def write_rate(db, files, clock, ledger, rate, seconds, tag, tick):
    """Writes rate rows a second for seconds. A write that fails is dropped, not retried."""
    start, acc, k, inserted, late = time.time(), 0.0, 0, 0, 0
    while True:
        target = start + k * tick
        if target >= start + seconds:
            break
        now = time.time()
        if target > now:
            time.sleep(target - now)
        elif now - target > tick:
            late += 1
        acc += rate * tick
        n = int(acc)
        acc -= n
        if n:
            logical = clock.next()
            rows = files.rows(n, logical)
            if db.run(lambda cur: cur.executemany(INSERT, rows)):
                ledger.add(logical, n, time.time(), tag)
                inserted += n
        k += 1
    return inserted, late, time.time() - start


def wait_drained(ledger, tag, timeout):
    t0 = time.time()
    while ledger.left(tag) and time.time() - t0 < timeout:
        time.sleep(0.2)
    return None if ledger.left(tag) else time.time() - t0


def step_stats(ledger, tag, start, end, warmup):
    """Throughput and latency of the rows committed after the warm-up of the step [start, end]."""
    steady = start + warmup
    with ledger.lock:
        lat = [(l, n) for when, l, n, t, commit in ledger.deleted if t == tag and commit >= steady]
        out = sum(n for when, l, n, t, commit in ledger.deleted if t == tag and steady <= when <= end)
        pend = [(p, n) for p, n in ledger.pending_log if start <= p <= end]
    growth = None
    if len(pend) > 4:
        q = [x for x in pend if x[0] >= steady] or pend
        growth = (q[-1][1] - q[0][1]) / max(q[-1][0] - q[0][0], 1e-3)
    return {"delivered_per_s": round(out / max(end - steady, 1e-3), 1), "latency_ms": percentiles(lat),
            "pending_end": pend[-1][1] if pend else None, "pending_max": max((n for _, n in pend), default=None),
            "pending_growth_per_s": None if growth is None else round(growth, 1)}


def timeline(ledger, path, t0):
    """Per second: rows committed, rows deleted, rows left at the last poll."""
    buckets = {}
    with ledger.lock:
        for commit, n, tag in ledger.inserted:
            buckets.setdefault(int(commit - t0), [0, 0, None])[0] += n
        for when, l, n, tag, commit in ledger.deleted:
            buckets.setdefault(int(when - t0), [0, 0, None])[1] += n
        for p, n in ledger.pending_log:
            buckets.setdefault(int(p - t0), [0, 0, None])[2] = n
    with open(path, "a") as f:
        for s in sorted(buckets):
            ins, dele, pend = buckets[s]
            f.write(json.dumps({"t": s, "epoch": t0 + s, "inserted": ins, "deleted": dele, "pending": pend}) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["ladder", "burst", "watch", "probe", "mkindex"])
    ap.add_argument("--index-name", default="", help="mkindex: index to (re)create with the projects mapping")
    ap.add_argument("--shards", type=int, default=1, help="mkindex: primary shards")
    ap.add_argument("--dataset", type=int, required=True, help="dataset inode id")
    ap.add_argument("--dir-inode", type=int, help="directory whose files the rows name")
    ap.add_argument("--rates", default="10,100,500,1000,2000")
    ap.add_argument("--step-seconds", type=float, default=60)
    ap.add_argument("--warmup", type=float, default=15)
    ap.add_argument("--tick", type=float, default=0.1)
    ap.add_argument("--drain-timeout", type=float, default=600)
    ap.add_argument("--burst", type=int, default=50000)
    ap.add_argument("--chunk", type=int, default=1000)
    ap.add_argument("--poll", type=float, default=0.1)
    ap.add_argument("--probe-every", type=float, default=0, help="seconds between probes, 0 for none")
    ap.add_argument("--probes", type=int, default=20, help="probe mode: number of probes")
    ap.add_argument("--opensearch", default="https://rest.elastic.service.consul:9200")
    ap.add_argument("--metrics-url", default="")
    ap.add_argument("--seconds", type=float, default=600, help="watch mode: longest watch")
    ap.add_argument("--idle-exit", type=float, default=20, help="watch mode: stop after this long with no rows")
    ap.add_argument("--timeline", default="", help="file to append the per-second timeline to")
    ap.add_argument("--label", default="")
    a = ap.parse_args()

    if a.mode == "watch":
        return watch(a)
    if a.mode == "mkindex":
        return mkindex(a)

    cur = connect().cursor()
    files = Files(cur, a.dir_inode, a.dataset, reserved=50)
    clock = Clock()
    ledger = Ledger()
    t0 = time.time()
    poller = Poller(ledger, clock.next(), a.poll)
    poller.start()
    prober = None
    if a.probe_every or a.mode == "probe":
        prober = Prober(files, clock, ledger, OpenSearch(a.opensearch), a.probe_every or 1e9)
        prober.start()

    if a.mode == "probe":
        pcur = connect().cursor()
        for _ in range(a.probes):
            prober.probe(pcur, "idle")
            time.sleep(1)
        wait_drained(ledger, "probe:idle", 60)
        lat = [l for _, l in prober.results if l is not None]
        rows = [(l, n) for _, l, n, tag, _ in ledger.deleted if tag == "probe:idle"]
        emit({"label": a.label, "mode": "probe", "probes": len(prober.results), "not_found": len(prober.results) - len(lat),
              "search_ms": percentiles([(l, 1) for l in lat]), "row_deleted_ms": percentiles(rows)})

    elif a.mode == "ladder":
        for rate in [float(r) for r in a.rates.split(",")]:
            tag = "rate:%g" % rate
            if prober:
                prober.tag = tag
            m0 = scrape(a.metrics_url)
            start = time.time()
            writer = Cursor()
            inserted, late, took = write_rate(writer, files, clock, ledger, rate, a.step_seconds, tag, a.tick)
            end = time.time()
            metrics = scrape(a.metrics_url)
            if prober:
                prober.tag = None
            drain = wait_drained(ledger, tag, a.drain_timeout)
            stats = step_stats(ledger, tag, start, end, a.warmup)
            probes = [l for t, l in (prober.results if prober else []) if t == tag and l is not None]
            # At a few rows a second the backlog wobbles by a row or two: growth under 1 row/s is noise.
            ok = stats["pending_growth_per_s"] is not None and stats["pending_growth_per_s"] < max(0.05 * rate, 1) \
                and drain is not None and drain < 30
            emit({"label": a.label, "mode": "ladder", "rate": rate, "offered_per_s": round(inserted / took, 1),
                  "late_ticks": late, "failed_writes": writer.errors, "start": round(start, 3), "end": round(end, 3), **stats,
                  "drain_s": None if drain is None else round(drain, 1), "keeps_up": ok,
                  "probe_search_ms": percentiles([(l, 1) for l in probes]) if probes else None,
                  "epipe_metrics": metrics, "poll_ms_p50": round(sorted(poller.poll_ms)[len(poller.poll_ms) // 2], 1)})
            if not ok:
                break

    elif a.mode == "burst":
        tag = "burst"
        start = time.time()
        written = 0
        while written < a.burst:
            n = min(a.chunk, a.burst - written)
            logical = clock.next()
            cur.executemany(INSERT, files.rows(n, logical))
            ledger.add(logical, n, time.time(), tag)
            written += n
        insert_s = time.time() - start
        peak_metrics = scrape(a.metrics_url)
        drain = wait_drained(ledger, tag, a.drain_timeout)
        end = time.time()
        with ledger.lock:
            dels = sorted((when, n) for when, l, n, t, c in ledger.deleted if t == tag)
            lat = [(l, n) for when, l, n, t, c in ledger.deleted if t == tag]
        first, last = (dels[0][0], dels[-1][0]) if dels else (None, None)
        # Best 10 s window of deletions: the drain rate once the pipeline is full.
        best, j, acc = 0, 0, 0
        for i in range(len(dels)):
            acc += dels[i][1]
            while dels[i][0] - dels[j][0] > 10:
                acc -= dels[j][1]
                j += 1
            best = max(best, acc)
        emit({"label": a.label, "mode": "burst", "rows": written, "insert_s": round(insert_s, 2),
              "insert_per_s": round(written / insert_s, 1), "start": round(start, 3), "end": round(end, 3),
              "drain_s": None if drain is None else round(drain + insert_s, 1),
              "first_delete_s": None if first is None else round(first - start, 2),
              "delivered_per_s": None if last is None else round(sum(n for _, n in dels) / max(last - start, 1e-3), 1),
              "best_10s_per_s": round(best / 10.0, 1), "latency_ms": percentiles(lat), "epipe_metrics": peak_metrics})

    poller.stopped.set()
    if prober:
        prober.stopped.set()
    if a.timeline:
        timeline(ledger, a.timeline, t0)


def mkindex(a):
    """(Re)creates --index-name with the projects index's mapping and analysis and --shards shards."""
    if not a.index_name.startswith("projects_bench"):
        sys.exit("mkindex only manages projects_bench* indices")
    os_ = OpenSearch(a.opensearch)
    mapping = os_.req("GET", "/projects/_mapping")["projects"]["mappings"]
    settings = os_.req("GET", "/projects/_settings")["projects"]["settings"]["index"]
    body = {"settings": {"number_of_shards": a.shards, "number_of_replicas": 0,
                         "refresh_interval": settings.get("refresh_interval", "1s")},
            "mappings": mapping}
    if "analysis" in settings:
        body["settings"]["analysis"] = settings["analysis"]
    os_.req("DELETE", "/" + a.index_name)
    emit({"mode": "mkindex", "index": a.index_name, "shards": a.shards,
          "result": os_.req("PUT", "/" + a.index_name, body)})


def watch(a):
    """Times each row a real HopsFS client writes: first poll that sees it to the first that does not."""
    cur = connect().cursor()
    seen = {}
    lat = []
    t0 = time.time()
    last_rows = t0
    first_row = None
    per_s = {}
    while time.time() - t0 < a.seconds:
        p = time.time()
        cur.execute("SELECT inode_id, logical_time FROM hdfs_metadata_log WHERE dataset_id = %s", (a.dataset,))
        now = set(cur.fetchall())
        for key in now:
            if key not in seen:
                seen[key] = p
                first_row = first_row or p
        gone = [k for k in seen if k not in now]
        for k in gone:
            lat.append(((p - seen.pop(k)) * 1000, 1))
        b = per_s.setdefault(int(p - t0), [0, 0])
        b[0] = len(now)
        b[1] += len(gone)
        if now:
            last_rows = p
        elif first_row and p - last_rows > a.idle_exit:
            break
        rest = a.poll - (time.time() - p)
        if rest > 0:
            time.sleep(rest)
    busy = [(s, v) for s, v in sorted(per_s.items()) if v[1]]
    deleted = sum(v[1] for _, v in busy)
    span = (busy[-1][0] - busy[0][0] + 1) if busy else 0
    emit({"label": a.label, "mode": "watch", "rows": deleted, "start": round(t0, 3),
          "first_row_epoch": first_row, "last_row_epoch": last_rows,
          "delivered_per_s": round(deleted / span, 1) if span else None,
          "pending_max": max((v[0] for v in per_s.values()), default=0), "latency_ms": percentiles(lat)})
    if a.timeline:
        with open(a.timeline, "a") as f:
            for s, (pend, dele) in sorted(per_s.items()):
                f.write(json.dumps({"t": s, "epoch": t0 + s, "deleted": dele, "pending": pend}) + "\n")


if __name__ == "__main__":
    main()
