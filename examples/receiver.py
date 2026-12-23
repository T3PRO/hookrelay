"""A receiver to try hookrelay with. It checks the signature and fails every third time.

uv run python examples/receiver.py whsec_...
"""

from __future__ import annotations

import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

from hookrelay import BadSignature, verify

SECRET = sys.argv[1]
seen: set[str] = set()
count = 0


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        global count
        count += 1
        body = self.rfile.read(int(self.headers["content-length"]))
        try:
            id = verify(SECRET, dict(self.headers), body)
        except BadSignature as error:
            return self.answer(401, str(error))
        if count % 3 == 0:
            return self.answer(500, "database is busy")
        if id in seen:  # A repeated message is normal: say yes, but do nothing.
            return self.answer(200, "already done")
        seen.add(id)
        print("new event", id, body.decode(), flush=True)
        self.answer(200, "thanks")

    def answer(self, status: int, text: str) -> None:
        self.send_response(status)
        self.end_headers()
        self.wfile.write(text.encode())


HTTPServer(("127.0.0.1", 9000), Receiver).serve_forever()
