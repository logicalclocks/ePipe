#!/usr/bin/env python3
"""Assert on the bulk requests bulk_stub.py recorded. Usage: check.py <scenario> <bulk.jsonl>"""
import base64
import json
import sys


def operations(path):
    """Each bulk action as (action, _id, doc), in the order ePipe sent them."""
    ops = []
    for line in open(path):
        lines = [l for l in json.loads(line)["body"].split("\n") if l.strip()]
        i = 0
        while i < len(lines):
            action, meta = next(iter(json.loads(lines[i]).items()))
            doc = None
            if action != "delete":
                i += 1
                doc = json.loads(lines[i])
                doc = doc.get("doc", doc)
            ops.append((action, meta["_id"], doc))
            i += 1
    return ops


def expect(ok, message):
    print(("PASS " if ok else "FAIL ") + message)
    return ok


def inode_doc(ops, inode_id, **fields):
    docs = [d for a, i, d in ops if a == "update" and i == inode_id and d.get("doc_type") == "inode"]
    return any(all(d.get(k) == v for k, v in fields.items()) for d in docs)


def actions(ops, inode_id):
    return [a for a, i, d in ops if i == inode_id]


def fs(ops):
    xattrs = [d for a, i, d in ops if a == "update" and i == 5 and "xattr" in d]
    auth = {json.loads(l).get("authorization") for l in open(sys.argv[2])}
    return all([
        expect(auth == {"Basic " + base64.b64encode(b"epipe:s3cret").decode()},
               "every request authenticated with the password from EPIPE_PASSWORD"),
        expect(any(i == 3 and d.get("doc_type") == "proj" and d.get("name") == "demo" and d.get("description") == ""
                   for a, i, d in ops if d), "project doc from ops_log, NULL description as empty string"),
        expect(any(i == 4 and d.get("doc_type") == "ds" and d.get("dataset_id") == 4
                   for a, i, d in ops if d), "dataset doc from ops_log"),
        expect(inode_doc(ops, 6, name="data.csv", project_id=119, dataset_id=4, user="demo__meb10000"),
               "log row written before startup indexed by recovery"),
        expect(inode_doc(ops, 5, name="café.csv", operation=0, size=1234),
               "Latin-1 file name read back and used as a key"),
        expect(xattrs == [{"xattr": {"owner_note": {"note": "résumé ✓"}}}], "binary xattr value kept as UTF-8"),
        expect(inode_doc(ops, 5, operation=2, size=4321, timestamp=3), "update carries the new size"),
        expect(actions(ops, 5)[-1] == "delete", "delete is the last action for the file"),
        expect(all(actions(ops, i) == ["delete"] for i in (7, 12, 13)),
               "training datasets, feature store and feature group file only deleted, never indexed"),
        expect(all(actions(ops, i) == ["delete"] for i in (20, 21)),
               "dataset and project deleted before ePipe read the log are deleted"),
        expect(actions(ops, 8) == ["delete", "update"]
               and inode_doc(ops, 8, name="td.csv", dataset_id=4, project_id=119, operation=4, size=10),
               "file moved out of the training datasets indexed in full"),
    ])


def reindex(ops):
    # 80 to 83 are the hidden files the upgrade scenario adds to ds and checks.
    ids = sorted({i for a, i, d in ops if a == "update" and d.get("doc_type")} - {80, 81, 82, 83})
    return all([
        expect(ids == [3, 4, 5, 6, 8], "only the project, ds and its files reindexed"),
        expect(any(i == 5 and "xattr" in d for a, i, d in ops if d), "xattr reindexed"),
    ])


def upgrade(ops):
    return all([
        expect(inode_doc(ops, 5, name="café.csv", modification_time=1700000000123, extension="csv", is_dir=False),
               "a file carries its modification time, extension and is_dir"),
        expect(inode_doc(ops, 6, extension="csv", modification_time=0, top_dir=""),
               "a NULL modification time written as 0, and a file in the dataset's root has no top directory"),
        expect(any(i == 4 and d.get("doc_type") == "ds" and d.get("name") == "ds" and d.get("is_dir") is True
                   and d.get("extension") == "" and d.get("user") == "demo__meb10000" for a, i, d in ops if d),
               "a dataset's own document carries its name, owner, is_dir and no extension"),
        expect(all(inode_doc(ops, i, hidden=True, top_dir=".git") for i in (80, 81, 82, 83))
               and inode_doc(ops, 5, hidden=False),
               "a rebuild marks a folder with a dot name, and all in it, as hidden"),
    ])


def added(ops):
    return all([
        expect(inode_doc(ops, 51, name="cat.png", dataset_id=50, extension="png", modification_time=1700000000501)
               and inode_doc(ops, 53, name="dog.png", dataset_id=50, project_id=119)
               and inode_doc(ops, 52, name="2026", is_dir=True),
               "the files and folders already in photos indexed, a subfolder's too"),
        expect(inode_doc(ops, 51, top_dir="") and inode_doc(ops, 52, top_dir="2026")
               and inode_doc(ops, 53, top_dir="2026"),
               "the walk gives each file and folder the directory right below the dataset that holds it"),
        expect(inode_doc(ops, 57, top_dir="2026", dataset_id=50),
               "a file added two directories down gets its top directory by walking up"),
        expect(all(inode_doc(ops, i, hidden=True) for i in (84, 85, 86))
               and all(inode_doc(ops, i, hidden=False) for i in (51, 52, 53, 57)),
               "the walk marks a file or folder with a dot name, and what the folder holds, as hidden"),
        expect(inode_doc(ops, 88, hidden=True, top_dir=".cache"),
               "a file added two directories below a hidden folder is hidden, by walking up"),
        expect(any(i == 50 and d.get("doc_type") == "ds" and d.get("name") == "photos" for a, i, d in ops if d),
               "photos' own document carries its name"),
        expect(not actions(ops, 55), "nothing in plainset, whose metadata is off, indexed"),
        expect(not actions(ops, 58), "a file still being written left to the row HopsFS logs when it is closed"),
    ])


def last_doc(ops, inode_id):
    docs = [d for a, i, d in ops if a == "update" and i == inode_id and "name" in d]
    return docs[-1] if docs else {}


def merge(into, doc):
    for key, value in doc.items():
        if isinstance(value, dict) and isinstance(into.get(key), dict):
            merge(into[key], value)
        else:
            into[key] = value


def final_doc(ops, inode_id):
    """What OpenSearch holds after the requests."""
    document = None
    for action, i, d in ops:
        if i != inode_id:
            continue
        if action == "delete":
            document = None
        elif "script" in d:
            (document or {}).get("xattr", {}).pop(d["script"]["params"]["name"], None)
        else:
            document = document or {}
            merge(document, json.loads(json.dumps(d)))
    return document


def moved(ops):
    return all([
        expect(last_doc(ops, 52).get("name") == "2027" and last_doc(ops, 52).get("top_dir") == "2027",
               "a renamed directory indexed under its new name"),
        expect(all(last_doc(ops, i).get("top_dir") == "2027" for i in (53, 56, 57)),
               "all below a renamed directory indexed with its new name as their top directory"),
        expect(last_doc(ops, 51).get("top_dir") == "", "a file beside it keeps its own"),
        expect(all(last_doc(ops, i).get("hidden") is False for i in (84, 85, 87, 88))
               and last_doc(ops, 86).get("hidden") is True,
               "all below a hidden folder renamed to a name without a dot no longer hidden, a dot file beside it still"),
        expect(any(i == 50 and d.get("description") == "holiday photos" for a, i, d in ops if d),
               "a changed description indexed, not the one ePipe had cached"),
    ])


def xattr_of(ops, inode_id, name):
    return [d["xattr"][name] for a, i, d in ops if a == "update" and i == inode_id and name in d.get("xattr", {})]


def faults(ops):
    scripts = [d["script"] for a, i, d in ops if a == "update" and i == 2005 and "script" in d]
    texts = [d["xattr"]["blob"] for a, i, d in ops if a == "update" and i == 2005 and "blob" in d.get("xattr", {})]
    return all([
        expect(sum(i == 2002 for a, i, d in ops) >= 6,
               "a request turned down with 429, 503, a proxy's 400 or a closed index sent until OpenSearch took it"),
        expect(actions(ops, 2003)[-1] == "update" and actions(ops, 2004)[-1] == "update",
               "a request too large for OpenSearch sent in parts"),
        expect(inode_doc(ops, 2006, name="after.csv"), "indexing goes on after a rejected document"),
        expect(texts == ["\ufffdA"], "an xattr that is not UTF-8 sent as UTF-8: %s" % texts),
        expect(xattr_of(ops, 2005, "deep") == ["[" * 52000],
               "an xattr nested deeper than OpenSearch takes sent as text, not parsed"),
        expect(xattr_of(ops, 2005, "big") == [""], "an xattr value over 64 KB sent empty"),
        expect(xattr_of(ops, 2005, "zero") == ["1\0a"], "an xattr value with a zero byte sent whole, as text"),
        expect(inode_doc(ops, 2007, name="“Ana’s” – €5.csv", dataset_id=4),
               "a file name with characters of Windows-1252 read back and used as a key"),
        expect([s["params"] for s in scripts] == [{"name": 'a"b'}] and 'a"b' not in scripts[0]["source"],
               "the name of a removed xattr passed to the script as a parameter"),
    ])


def last_tags(ops, inode_id):
    docs = [d for a, i, d in ops if a == "update" and i == inode_id and d and "tags" in d]
    return docs[-1]["tags"] if docs else None


def tags_walk(ops):
    xattr_names = {k for a, i, d in ops if a == "update" and i == 61 and d and "xattr" in d for k in d["xattr"]}
    return all([
        expect(last_tags(ops, 61) == [
            {"schema": "classification", "schema_id": 5, "value": '{"level":"restricted"}'},
            {"schema": "owner", "value": '"jim"'}],
            "the walk indexes a file's tags, a per-schema one over the legacy entry, a malformed one left out"),
        expect(xattr_names == {"note"}, "only the plain xattr under xattr, never a tag: %s" % sorted(xattr_names)),
    ])


def tags_live(ops):
    return expect(last_tags(ops, 61) == [
        {"schema": "classification", "value": "old"},
        {"schema": "owner", "schema_id": 6, "value": '"ana"'}],
        "a tag added keeps its siblings, and a removed per-schema tag leaves the legacy entry as HopsFS holds it: %s"
        % last_tags(ops, 61))


def moves(ops):
    xattr_names = {k for a, i, d in ops if i == 71 and d and "xattr" in d for k in d["xattr"]}
    return all([
        expect(set(actions(ops, 71)) == {"update"} and last_doc(ops, 71).get("name") == "now.csv",
               "a row with the old name of a renamed file writes the file as it is, and never deletes it"),
        expect(actions(ops, 72) == [], "a row of a file that has left the dataset writes nothing"),
        expect(inode_doc(ops, 75, top_dir="alice") and last_doc(ops, 75).get("top_dir") == "bob",
               "a file whose folder left the dataset and came back elsewhere gets its new top directory"),
        expect(actions(ops, 75)[-1] == "update" and actions(ops, 998) == ["delete"],
               "a row of a deleted dataset deletes only the document of a file that is gone too"),
        expect(xattr_names == {"note"}, "only xattrs of the user namespace indexed: %s" % sorted(xattr_names)),
        expect(actions(ops, 75).count("delete") >= 3 and final_doc(ops, 75).get("name") == "a.txt"
               and final_doc(ops, 75).get("top_dir") == "bob" and final_doc(ops, 75).get("dataset_id") == 4
               and final_doc(ops, 75).get("user") == "demo__meb10000" and final_doc(ops, 75).get("group") == "demo__ds",
               "late rows of a file's time outside its dataset write all of its document again"),
        expect(any(i == 71 and d and "script" in d for a, i, d in ops)
               and final_doc(ops, 71).get("xattr") == {"note": {"a": 1}},
               "a late row of an xattr's removal writes the value it has now"),
        expect(inode_doc(ops, 79, name="back.csv") and xattr_of(ops, 79, "note") and last_tags(ops, 79)
               and final_doc(ops, 79).get("name") == "back.csv" and not final_doc(ops, 79).get("xattr")
               and not final_doc(ops, 79).get("tags"),
               "a file that lost its xattrs and tags while it was outside the dataset has none when it is back"),
        expect(actions(ops, 997) == [] and actions(ops, 15) == [],
               "late rows of the xattrs of a file without a document write none"),
        expect(actions(ops, 996) == ["delete"], "the Add of a dataset whose directory is gone deletes its document"),
        expect(actions(ops, 92) == ["delete"], "a file that is open has no document until it is closed"),
        expect(last_doc(ops, 90).get("name") == "brief" and final_doc(ops, 90) is None and final_doc(ops, 91) is None,
               "a dataset deleted while ePipe walks it has no document afterwards"),
    ])


def held(ops):
    return all([
        expect(last_doc(ops, 70).get("name") == "held-dir", "the directory indexed under its new name"),
        expect(last_doc(ops, 75).get("top_dir") == "carol",
               "a file two directories down gets the new top directory when only its parent was still cached"),
    ])


def fallback(ops):
    return expect(inode_doc(ops, 6, project_id=119, dataset_id=4), "dataset resolved to its project through inode_idx")


FILES = range(1000, 1300)


def backlog(ops):
    expected = {i: ["delete"] * 3 if i % 10 == 0 else ["update"] * 3 for i in FILES}
    times = {i: [d["timestamp"] for a, n, d in ops if n == i and d and "timestamp" in d] for i in FILES}
    wrong = [i for i in FILES if actions(ops, i) != expected[i] or times[i] != sorted(times[i])
             or i % 10 != 0 and times[i][-1] != 4]
    return all([
        expect(not wrong, "each change of 300 files indexed once and in order" +
               (": %s got %s" % (wrong[0], actions(ops, wrong[0])) if wrong else "")),
        expect(all(inode_doc(ops, i, size=i, dataset_id=4) for i in FILES if i % 10 != 0), "documents carry the files' sizes"),
    ])


def missed(ops):
    document = final_doc(ops, 75) or {}
    return expect(inode_doc(ops, 75, top_dir="carol") and document.get("top_dir") == "alice",
                  "a file whose folder moved while events were missed gets its new top directory: %s"
                  % document.get("top_dir"))


def lost(ops):
    expected = {i: 67 if i < 1150 else 1 if i < 1200 else 0 for i in FILES}
    counts = {i: actions(ops, i).count("update") for i in FILES}
    wrong = [i for i in FILES if counts[i] != expected[i]]
    return expect(not wrong, "each of 10,100 changes to 200 files indexed once, none lost" +
                  (": %s got %s" % (wrong[0], counts[wrong[0]]) if wrong else ""))


def restart(ops):
    return expect(all(inode_doc(ops, i, size=i, timestamp=200) for i in (1001, 1002)),
                  "updates before the failure and after RonDB came back indexed")


def initial(ops):
    return expect(inode_doc(ops, 1003, size=1003, timestamp=300), "update written after the restore indexed")


ops = operations(sys.argv[2])
sys.exit(0 if {"fs": fs, "reindex": reindex, "upgrade": upgrade, "added": added, "moved": moved, "faults": faults, "tags-walk": tags_walk, "tags-live": tags_live, "moves": moves, "held": held, "fallback": fallback, "backlog": backlog, "missed": missed, "lost": lost,
               "restart": restart, "initial": initial}[sys.argv[1]](ops) else 1)
