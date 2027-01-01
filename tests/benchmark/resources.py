#!/usr/bin/env python3
"""Average CPU (cores), CPU throttling and peak memory per container over a time window, from
sample.sh's output. Usage: resources.py <samples.jsonl> <start epoch> <end epoch>"""
import json
import sys


def window(path, start, end):
    rows = [json.loads(l) for l in open(path) if l.strip()]
    rows = [r for r in rows if start - 5 <= r["epoch"] <= end + 5]
    out = {}
    for name in ("epipe", "ndbmtd", "mysqld", "opensearch"):
        series = [(r["epoch"], r[name]) for r in rows if name in r]
        if len(series) < 2:
            continue
        # One pod across the window: a restart resets the counters.
        series = [s for s in series if s[1]["pod"] == series[-1][1]["pod"]]
        if len(series) < 2:
            continue
        (t0, a), (t1, b) = series[0], series[-1]
        out[name] = {"cpu_cores": round((b["cpu_usec"] - a["cpu_usec"]) / 1e6 / (t1 - t0), 2),
                     "throttled_share": round((b["throttled_usec"] - a["throttled_usec"]) / 1e6 / (t1 - t0), 2),
                     "mem_max_mib": round(max(s[1]["mem"] for s in series) / 2**20)}
    return out


if __name__ == "__main__":
    print(json.dumps(window(sys.argv[1], float(sys.argv[2]), float(sys.argv[3]))))
