#!/usr/bin/env python3
"""
Simple SSE (Server-Sent Events) test server for IoT clients (e.g., SIM7000 over LTE).
- Endpoint:  GET /events            -> SSE stream
- Endpoint:  GET /send?msg=...      -> Broadcast a message to all connected clients
- Endpoint:  GET /health            -> Health check (200 OK)
- Auto generator: sends a test JSON message every 2 seconds (can be disabled with --no-auto)
Run:
  pip install flask
  python sse_server.py --host 0.0.0.0 --port 8080
Then on client:
  curl -N -H "Accept: text/event-stream" http://<server-ip>:8080/events
"""

import argparse
import json
import queue
import threading
import time
from typing import List, Tuple

from flask import Flask, Response, request, jsonify

app = Flask(__name__)

# Each client is a (queue.Queue[str], last_activity_ts) pair
clients: List[Tuple[queue.Queue, float]] = []
clients_lock = threading.Lock()

# Global auto message producer control
auto_producer_thread = None
auto_producer_running = False

# Event id counter (simple integer)
event_id_lock = threading.Lock()
event_id = 0

HEARTBEAT_INTERVAL = 15  # seconds
CLIENT_INACTIVE_TIMEOUT = 120  # seconds without activity -> cleanup


def next_event_id() -> int:
    global event_id
    with event_id_lock:
        event_id += 1
        return event_id


def sse_format(data: str, event: str = "message", eid: int = None) -> str:
    """
    Build a valid SSE frame. Data may contain newlines; they are split into multiple data: lines.
    """
    lines = []
    if eid is not None:
        lines.append(f"id: {eid}")
    if event:
        lines.append(f"event: {event}")
    for part in str(data).split("\n"):
        lines.append(f"data: {part}")
    # End of event is a blank line
    return "\n".join(lines) + "\n\n"


def broadcast(data: str, event: str = "message", eid: int = None):
    """
    Send an event to all connected clients.
    """
    frame = sse_format(data, event=event, eid=eid)
    with clients_lock:
        for q, _ in list(clients):
            try:
                q.put_nowait(frame)
            except queue.Full:
                # Drop if client's queue is full
                pass


def heartbeat_worker():
    """
    Periodically enqueue heartbeat comments for all clients.
    """
    while True:
        time.sleep(HEARTBEAT_INTERVAL)
        now = int(time.time())
        hb = f": heartbeat {now}\n\n"
        with clients_lock:
            # cleanup inactive clients
            for item in list(clients):
                q, last_ts = item
                if (time.time() - last_ts) > CLIENT_INACTIVE_TIMEOUT:
                    clients.remove(item)
                    continue
                try:
                    q.put_nowait(hb)
                except queue.Full:
                    pass


def auto_message_producer():
    """
    Sends a demo JSON message every 2 seconds.
    """
    global auto_producer_running
    i = 0
    while auto_producer_running:
        payload = {"msg": "hello from server", "count": i, "ts": int(time.time())}
        eid = next_event_id()
        broadcast(json.dumps(payload), event="message", eid=eid)
        i += 1
        for _ in range(20):
            if not auto_producer_running:
                break
            time.sleep(0.1)


@app.route("/events")
def events():
    """
    SSE stream endpoint.
    Supports Last-Event-ID for resume.
    """
    last_id = request.headers.get("Last-Event-ID")
    app.logger.info("Client connected, Last-Event-ID=%s", last_id)

    q: queue.Queue = queue.Queue(maxsize=100)
    client_tuple = (q, time.time())
    with clients_lock:
        clients.append(client_tuple)

    def gen():
        try:
            # Initial retry hint (optional): tells clients how long to wait before reconnect (ms)
            yield "retry: 10000\n\n"
            while True:
                try:
                    item = q.get(timeout=HEARTBEAT_INTERVAL + 5)
                except queue.Empty:
                    # idle, send a comment to keep connection alive
                    yield f": keepalive {int(time.time())}\n\n"
                else:
                    # update last activity timestamp
                    with clients_lock:
                        for idx, (cq, _) in enumerate(clients):
                            if cq is q:
                                clients[idx] = (cq, time.time())
                                break
                    yield item
        except GeneratorExit:
            # client disconnected
            pass
        finally:
            with clients_lock:
                for it in list(clients):
                    if it[0] is q:
                        clients.remove(it)

    headers = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "Access-Control-Allow-Origin": "*",
    }
    return Response(gen(), headers=headers)


@app.route("/send")
def send():
    """
    Broadcast a custom message: /send?msg=hello&event=update
    """
    msg = request.args.get("msg", "hello from /send")
    ev = request.args.get("event", "message")
    eid = next_event_id()
    broadcast(msg, event=ev, eid=eid)
    return jsonify({"ok": True, "sent": {"event": ev, "id": eid, "data": msg}})


@app.route("/health")
def health():
    return "OK", 200


def main():
    parser = argparse.ArgumentParser(description="Simple SSE test server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--no-auto", action="store_true", help="Disable auto message producer")
    args = parser.parse_args()

    # Start heartbeat background worker
    t = threading.Thread(target=heartbeat_worker, daemon=True)
    t.start()

    # Optional auto-producer
    global auto_producer_running, auto_producer_thread
    if not args.no_auto:
        auto_producer_running = True
        auto_producer_thread = threading.Thread(target=auto_message_producer, daemon=True)
        auto_producer_thread.start()

    app.run(host=args.host, port=args.port, threaded=True)


if __name__ == "__main__":
    main()
