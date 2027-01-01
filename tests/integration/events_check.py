"""Checks the events that events.sh reads from Kafka, given as lines of partition, key and value."""

import json
import sys

ALL = ["all"]
BOTH = ["all", "csv-in"]
DS = "/Projects/demo/ds"
# id, type, path, rules and the fields that not every event has, per file in the order of its events.
EXPECTED = {
    "100": [
        ("100-1", "created", DS + "/in/a.csv", BOTH, {"user": "demo__meb10000"}),
        ("100-2", "modified", DS + "/in/a.csv", ALL, {}),
        ("100-3", "attributes", DS + "/in/a.csv", ALL, {}),
        ("100-4", "tagged", DS + "/in/a.csv", ALL, {}),
        ("100-5", "moved_from", DS + "/in/a.csv", ALL, {"new_path": DS + "/out/a.csv"}),
        ("100-6", "moved_to", DS + "/out/a.csv", ALL, {"old_path": DS + "/in/a.csv"}),
        ("100-7", "moved_from", DS + "/out/a.csv", ALL, {"new_path": DS + "/in/a.csv"}),
        ("100-8", "moved_to", DS + "/in/a.csv", BOTH, {"old_path": DS + "/out/a.csv"}),
        ("100-9", "deleted", DS + "/in/a.csv", ALL, {}),
    ],
    # Into another project: neither side learns the other's path.
    "101": [
        ("101-1", "created", DS + "/in/b.txt", ALL, {}),
        ("101-2", "moved_from", DS + "/in/b.txt", ALL, {}),
        ("101-3", "moved_to", "/Projects/other/theirs/b.txt", ["theirs"], {}),
    ],
    # A directory: its own name does not count for a rule with a suffix, but it may hold files that do.
    "102": [
        ("102-1", "created", DS + "/in/sub.csv", ALL, {}),
        ("102-2", "moved_from", DS + "/in/sub.csv", ALL, {"new_path": DS + "/x"}),
        ("102-3", "moved_to", DS + "/x", ALL, {"old_path": DS + "/in/sub.csv"}),
    ],
    "103": [
        ("103-1", "moved_from", DS + "/in", ALL, {"new_path": DS + "/gone"}),
        ("103-2", "moved_to", DS + "/gone", ALL, {"old_path": DS + "/in"}),
        ("103-3", "moved_from", DS + "/gone", ALL, {"new_path": DS + "/in"}),
        ("103-4", "moved_to", DS + "/in", BOTH, {"old_path": DS + "/gone"}),
    ],
    "104": [("104-1", "created", DS + "/in2/c.csv", ALL, {})],
    "105": [("105-1", "created", DS + "/in/caf\u00e9.csv", BOTH, {})],
    # To and from a place without events.
    "106": [("106-1", "moved_from", DS + "/in/f", ALL, {})],
    "107": [("107-2", "moved_to", DS + "/f", ALL, {})],
    # Neither the directory that an upload is collected in nor its chunks.
    "110": [
        ("110-1", "created", DS + "/in/u.csv.temp/1a", ALL, {}),
        ("110-2", "created", DS + "/in/v.temp", ALL, {}),
    ],
    "111": [("111-2", "moved_to", DS + "/in/w.temp", BOTH, {})],
}
DIRS = {"102", "103", "111"}


def read(path):
    with open(path, encoding="utf-8") as records:
        for line in records:
            partition, key, value = line.rstrip("\n").split("\t", 2)
            yield partition, key, json.loads(value)


def check_types(records):
    failures = []
    events = {}
    for _, key, event in read(records):
        if key != str(event["inode"]) or event["id"] != f"{event['inode']}-{event['sequence']}":
            failures.append(f"key {key} of {event}")
        events.setdefault(key, []).append(event)
    # The topics of two projects are read side by side.
    for file in events.values():
        file.sort(key=lambda event: event["project"])
    for key in sorted(EXPECTED.keys() | events.keys()):
        found = [
            (
                e["id"],
                e["type"],
                e["path"],
                e["rules"],
                {name: e[name] for name in ("user", "old_path", "new_path") if name in e},
            )
            for e in events.get(key, [])
        ]
        if found != EXPECTED.get(key, []):
            failures.append(f"file {key}: {found}")
        for event in events.get(key, []):
            other = event["path"].startswith("/Projects/other/")
            if (
                (event["project"], event["dataset"]) != (("other", "theirs") if other else ("demo", "ds"))
                or event["version"] != 1
                or event["time"] != "2025-12-30T09:32:55.120Z"
                or event["is_dir"] != (key in DIRS)
            ):
                failures.append(f"fields of {event}")
    return failures, f"{sum(map(len, events.values()))} events as expected"


def check_stream(records, written, options):
    """The first copy of each event comes in order, unless events may come late, and none is missing."""
    failures = []
    partitions = {}
    highest = {}
    seen = {}
    repeats = overflows = late = 0
    for partition, key, event in read(records):
        if event["type"] == "overflow":
            overflows += 1
            highest = {inode: last for inode, last in highest.items() if partitions[inode] != partition}
            continue
        if partitions.setdefault(key, partition) != partition:
            failures.append(f"file {key} in partitions {partition} and {partitions[key]}")
        if event["sequence"] in seen.setdefault(key, set()):
            repeats += 1
        elif event["sequence"] < highest.get(key, 0) and "late" in options:
            late += 1
        elif event["sequence"] < highest.get(key, 0):
            failures.append(f"file {key}: {event['sequence']} after {highest[key]}")
        seen[key].add(event["sequence"])
        highest[key] = max(highest.get(key, 0), event["sequence"])
    changes = 0
    with open(written, encoding="utf-8") as rows:
        for row in rows:
            inode, sequence = row.split()
            changes += 1
            if int(sequence) not in seen.get(inode, set()):
                failures.append(f"file {inode}: {sequence} is missing")
    if changes == 0:
        failures.append("no changes")
    if "no-repeats" in options and repeats:
        failures.append(f"{repeats} repeats")
    if bool(overflows) != ("overflow" in options):
        failures.append(f"{overflows} overflows")
    return failures, f"{changes} changes published, {late} of them late, {repeats} events more than once"


if sys.argv[1] == "types":
    failures, result = check_types(sys.argv[2])
else:
    failures, result = check_stream(sys.argv[2], sys.argv[3], sys.argv[4:])
for failure in failures[:10]:
    print("FAIL", failure)
if failures:
    sys.exit(f"{len(failures)} failures")
print("PASS", result)
