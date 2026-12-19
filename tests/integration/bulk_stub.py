#!/usr/bin/env python3
"""Stand-in for OpenSearch: records each bulk request body and answers success, and keeps the
indices and the _meta of their mappings for ePipe's index check. Usage:
bulk_stub.py <port> <bulk.jsonl> <index.jsonl>"""
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(sys.argv[1])
BULK = sys.argv[2]
INDEX_OPS = sys.argv[3]
# Index name to the _meta of its mapping.
INDICES = {}
LOCK = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _reply(self, body, code=200):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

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
        with open(BULK, "a") as f:
            f.write(json.dumps({"method": "POST", "path": self.path, "body": body,
                                "authorization": self.headers.get("Authorization")}) + "\n")
        with LOCK:
            for line in body.split("\n"):
                if line.strip():
                    action = next(iter(json.loads(line).values()))
                    if isinstance(action, dict) and "_index" in action:
                        INDICES.setdefault(action["_index"], {})
        self._reply({"took": 1, "errors": False, "items": []})

    def do_GET(self):
        parts = self._parts()
        if len(parts) == 2 and parts[1] == "_mapping":
            with LOCK:
                if parts[0] not in INDICES:
                    return self._reply({"error": {"type": "index_not_found_exception"}, "status": 404}, 404)
                meta = INDICES[parts[0]]
                return self._reply({parts[0]: {"mappings": {"_meta": meta} if meta else {}}})
        self._reply({"version": {"number": "2.19.0", "distribution": "opensearch"}})

    def do_PUT(self):
        body = self._body()
        self._record(body)
        parts = self._parts()
        with LOCK:
            if len(parts) == 1:
                if parts[0] in INDICES:
                    return self._reply({"error": {"type": "resource_already_exists_exception"}, "status": 400}, 400)
                INDICES[parts[0]] = {}
                return self._reply({"acknowledged": True, "index": parts[0]})
            if parts[0] not in INDICES:
                return self._reply({"error": {"type": "index_not_found_exception"}, "status": 404}, 404)
            # Like OpenSearch, a new _meta replaces the old one whole.
            INDICES[parts[0]] = json.loads(body).get("_meta", INDICES[parts[0]])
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
