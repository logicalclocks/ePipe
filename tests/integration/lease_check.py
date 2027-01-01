#!/usr/bin/env python3
"""Checks what the instances of lease.sh sent. Usage: lease_check.py <bulk.jsonl> <files.tsv> <instances>
files.tsv holds the inode id and the size of each file in RonDB. instances are those that sent changes of files, in the
order they did; an instance that sends again after another has is one that did not know it had lost its lease. With a
* at the end, more may follow."""
import base64
import json
import sys

requests = [json.loads(line) for line in open(sys.argv[1])]
sizes = dict(tuple(map(int, line.split("\t"))) for line in open(sys.argv[2]))
expected = sys.argv[3]

senders = []
indexed = {}
for request in sorted(requests, key=lambda r: r["time"]):
    lines = [json.loads(l) for l in request["body"].split("\n") if l.strip()]
    changed = False
    for action, document in zip(lines, lines[1:]):
        target = next(iter(action.values()))
        if isinstance(target, dict) and "_id" in target and int(target["_id"]) in sizes and "size" in document.get("doc", {}):
            indexed[int(target["_id"])] = document["doc"]["size"]
            changed = True
    sender = base64.b64decode(request["authorization"].split(" ")[1]).decode().split(":")[0]
    if changed and (not senders or senders[-1] != sender):
        senders.append(sender)

failed = False


def expect(ok, what):
    global failed
    print(("PASS " if ok else "FAIL ") + what)
    failed |= not ok


sent = " ".join(senders)
expect(sent == expected or (expected.endswith("*") and sent.startswith(expected[:-1])),
       f"changes sent by '{sent}', expected '{expected}'")
wrong = {i: (indexed[i], size) for i, size in sizes.items() if i in indexed and indexed[i] != size}
missing = sorted(sizes.keys() - indexed.keys())
expect(sizes and not wrong and not missing, f"the last document of each of {len(sizes)} files is current"
       + (f"; wrong (indexed, RonDB): {dict(list(wrong.items())[:5])}" if wrong else "")
       + (f"; {len(missing)} without a document: {missing[:5]}" if missing else ""))
sys.exit(failed)
