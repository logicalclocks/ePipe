#!/usr/bin/env python3
"""Stand-in for the OpenSearch bulk API: records each request body, answers success."""
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(sys.argv[1])
OUT = sys.argv[2]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _reply(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(n).decode()
        with open(OUT, "a") as f:
            f.write(json.dumps({"method": "POST", "path": self.path, "body": body,
                                "authorization": self.headers.get("Authorization")}) + "\n")
        self._reply({"took": 1, "errors": False, "items": []})

    do_PUT = do_POST

    def do_GET(self):
        self._reply({"version": {"number": "2.19.0", "distribution": "opensearch"}})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
