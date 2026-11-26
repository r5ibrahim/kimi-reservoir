"""A tiny mock of the kimi.com chat UI used to test the browser adapter.

Page state (logged in / logged out / challenge) is decided at page load; reply behaviour
(stream, stall, usage limit, error...) is read from /__mode on every send, so tests can
switch scenarios without reloading.
"""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PAGE = (Path(__file__).parent / "page.html").read_text(encoding="utf-8")


class MockKimi:
    def __init__(self, port: int = 0) -> None:
        self.port = port
        self.mode = "normal"  # normal | stall | limit | limit_inline | midlimit | error | silent
        self.page = "logged_in"  # logged_in | logged_out | challenge
        self._srv: ThreadingHTTPServer | None = None

    @property
    def url(self) -> str:
        assert self._srv is not None
        return f"http://127.0.0.1:{self._srv.server_address[1]}/"

    def render(self) -> str:
        html = PAGE
        if self.page == "logged_out":
            html = html.replace("<!--AUTH-->", '<button id="login">Log in</button>')
        else:
            html = html.replace("<!--AUTH-->", '<button aria-label="Account">Account</button>')
        if self.page == "challenge":
            html = html.replace(
                "<!--CHALLENGE-->",
                '<div role="dialog"><p>Please verify you are human to continue.</p></div>',
            ).replace('id="composer"', 'id="composer" hidden')
        return html

    def start(self) -> MockKimi:
        mock = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):  # quiet
                pass

            def do_GET(self):  # noqa: N802
                if self.path.startswith("/__mode"):
                    body, ctype = mock.mode.encode(), "text/plain"
                else:
                    body, ctype = mock.render().encode(), "text/html; charset=utf-8"
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self._srv = ThreadingHTTPServer(("127.0.0.1", self.port), H)
        threading.Thread(target=self._srv.serve_forever, daemon=True).start()
        return self

    def stop(self) -> None:
        if self._srv:
            self._srv.shutdown()
            self._srv.server_close()


if __name__ == "__main__":  # manual poking: python tests/mock_site/server.py
    import sys
    import time

    m = MockKimi(int(sys.argv[1]) if len(sys.argv) > 1 else 0).start()
    print("mock kimi at", m.url)
    while True:
        time.sleep(3600)
