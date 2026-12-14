"""Live events for the web dashboard (what goes IN to a worker and what comes OUT).

Every worker (in any container) sends a small JSON message to the dashboard
running on the master:  POST http://master:8000/api/event

Events are OFF unless the environment variable EVENTS_URL is set, so the
benchmarks and the correctness test are never slowed down by them.
"""
import json
import os
import socket
import time
import urllib.request

EVENTS_URL = os.environ.get("EVENTS_URL", "")
RUN_ID = os.environ.get("RUN_ID", "")
HOST = socket.gethostname()


def enabled():
    return bool(EVENTS_URL)


def emit(kind, **data):
    """Send one event; never crash the computation if the dashboard is down."""
    if not EVENTS_URL:
        return
    payload = {"type": kind, "node": HOST, "run_id": RUN_ID, "ts": time.time(), **data}
    try:
        req = urllib.request.Request(
            EVENTS_URL, data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        urllib.request.urlopen(req, timeout=1).read()
    except Exception:
        pass
