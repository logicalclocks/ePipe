#!/usr/bin/env python3
"""Stand-in for OpenSearch: records each bulk request body and answers success, and keeps the
indices and the _meta of their mappings for ePipe's index check. Usage:
bulk_stub.py <port> <bulk.jsonl> <index.jsonl>
bulk_stub.py <port>, for a server that answers every request with 503."""
import base64
import json
import os
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(sys.argv[1])
UNAVAILABLE = len(sys.argv) == 2
BULK, INDEX_OPS = (None, None) if UNAVAILABLE else sys.argv[2:4]
CONTROL = os.path.dirname(BULK or "")
# While this file exists, a request that names held-dir gets no answer; with a user's name in the file, only that user's.
HOLD = os.path.join(CONTROL, "hold")
# Makes the next bulk request find the projects index deleted, as by an operator.
DROP = os.path.join(CONTROL, "drop")
# Makes the next read of a mapping get the 404 of a proxy that has no route to OpenSearch.
NO_ROUTE = os.path.join(CONTROL, "no-route")
# Index name to its UUID and the _meta of its mapping.
INDICES = {}
LOCK = threading.Lock()
BUSY = {"seen": 0}


def index():
    """A new, empty index."""
    return {"uuid": str(uuid.uuid4()), "meta": {}}


def once(control):
    """Whether the test left this control file, which counts for one request."""
    try:
        os.remove(control)
        return True
    except FileNotFoundError:
        return False


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _reply(self, body, code=200):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except BrokenPipeError:
            pass  # ePipe was killed while it waited

    def _body(self):
        n = int(self.headers.get("Content-Length", 0))
        return self.rfile.read(n).decode()

    def _parts(self):
        return self.path.split("?")[0].strip("/").split("/")

    def _record(self, body):
        with open(INDEX_OPS, "a") as f:
            f.write(json.dumps({"method": self.command, "path": self.path, "body": body}) + "\n")

    def do_POST(self):
        body = self._body()
        if UNAVAILABLE:
            return self._reply({"message": "OpenSearch Security not initialized."}, 503)
        with open(BULK, "a") as f:
            f.write(json.dumps({"method": "POST", "path": self.path, "body": body,
                                "authorization": self.headers.get("Authorization"), "time": time.monotonic()}) + "\n")
        with LOCK:
            if once(DROP):
                INDICES.pop("projects", None)
            for line in body.split("\n"):
                if line.strip():
                    action = next(iter(json.loads(line).values()))
                    if isinstance(action, dict) and "_index" in action:
                        INDICES.setdefault(action["_index"], index())
        self._answer_bulk(body)

    def _held(self):
        try:
            with open(HOLD) as f:
                user = f.read().strip()
        except FileNotFoundError:
            return False
        credentials = (self.headers.get("Authorization") or " ").split(" ")[1]
        return not user or base64.b64decode(credentials).decode().split(":")[0] == user

    def _answer_bulk(self, body):
        """Success, unless a document's name asks for one of the ways OpenSearch turns a request down."""
        lines = [json.loads(l) for l in body.split("\n") if l.strip()]
        actions = [l for l in lines if any(isinstance(v, dict) and "_index" in v for v in l.values())]
        with LOCK:
            BUSY["seen"] += "busy.csv" in body
            busy = BUSY["seen"] if "busy.csv" in body else 0
        if busy == 1:
            return self._reply({"error": {"type": "circuit_breaking_exception", "reason": None}, "status": 429}, 429)
        if busy == 2:
            return self._reply({"took": 1, "errors": True, "items": [{"update": {
                "_id": "busy", "status": 429, "error": {"type": "es_rejected_execution_exception", "reason": "full"}}}]})
        if busy == 3:
            return self._reply({"message": "OpenSearch Security not initialized."}, 503)
        if busy == 4:
            return self._reply({"message": "Bad Request"}, 400)
        if busy == 5:
            return self._reply({"took": 1, "errors": True, "items": [{"update": {
                "_id": "busy", "status": 400, "error": {"type": "index_closed_exception", "reason": "closed"}}}]})
        while "held-dir" in body and self._held():
            time.sleep(0.2)
        if "too-large" in body and len(actions) > 1:
            return self._reply({"error": "Request Entity Too Large"}, 413)
        rejected = [l for l in lines if l.get("doc", {}).get("name") == "reject.csv"]
        self._reply({"took": 1, "errors": bool(rejected), "items": [{"update": {
            "_id": "reject", "status": 400, "error": {"type": "mapper_parsing_exception", "reason": "no"}}}
            for _ in rejected]})

    def do_GET(self):
        parts = self._parts()
        if UNAVAILABLE:
            return self._reply({"message": "OpenSearch Security not initialized."}, 503)
        if parts[0] and (len(parts) == 1 or parts[1] == "_mapping"):
            if once(NO_ROUTE):
                return self._reply({"message": "no Route matched with those values"}, 404)
            with LOCK:
                if parts[0] not in INDICES:
                    return self._reply({"error": {"type": "index_not_found_exception"}, "status": 404}, 404)
                found = INDICES[parts[0]]
                answer = {"mappings": {"_meta": found["meta"]} if found["meta"] else {}}
                if len(parts) == 1:
                    answer["settings"] = {"index": {"uuid": found["uuid"]}}
                return self._reply({parts[0]: answer})
        self._reply({"version": {"number": "2.19.0", "distribution": "opensearch"}})

    def do_PUT(self):
        body = self._body()
        self._record(body)
        parts = self._parts()
        with LOCK:
            if len(parts) == 1:
                if parts[0] in INDICES:
                    return self._reply({"error": {"type": "resource_already_exists_exception"}, "status": 400}, 400)
                INDICES[parts[0]] = index()
                return self._reply({"acknowledged": True, "index": parts[0]})
            if parts[0] not in INDICES:
                return self._reply({"error": {"type": "index_not_found_exception"}, "status": 404}, 404)
            # Like OpenSearch, a new _meta replaces the old one whole.
            INDICES[parts[0]]["meta"] = json.loads(body).get("_meta", INDICES[parts[0]]["meta"])
            return self._reply({"acknowledged": True})

    def do_DELETE(self):
        self._record("")
        name = self._parts()[0]
        with LOCK:
            if name not in INDICES:
                return self._reply({"error": {"type": "index_not_found_exception"}, "status": 404}, 404)
            del INDICES[name]
        self._reply({"acknowledged": True})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
