"""Slow-response test server for the AI On-Call Engineer project.

Run from a second VS Code terminal:
    python slow_test_server.py

The server listens on http://127.0.0.1:5997 and deliberately waits 3 seconds
before responding. It is only for testing response-time monitoring.
Stop it with Ctrl+C.
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import time


HOST = "127.0.0.1"
PORT = 5997
DELAY_SECONDS = 3


class SlowResponseHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        time.sleep(DELAY_SECONDS)
        body = (
            f"Slow test server is working. "
            f"Response delay: {DELAY_SECONDS} seconds.\n"
        ).encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        time.sleep(DELAY_SECONDS)
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()

    def log_message(self, format_string, *args):
        print(f"[{self.log_date_time_string()}] {format_string % args}")


if __name__ == "__main__":
    server = ThreadingHTTPServer((HOST, PORT), SlowResponseHandler)
    print(f"Slow test server running at http://{HOST}:{PORT}")
    print(f"Each request will take about {DELAY_SECONDS} seconds.")
    print("Keep this terminal open. Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping slow test server...")
    finally:
        server.server_close()
