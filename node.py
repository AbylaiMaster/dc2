#!/usr/bin/env python3

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import request, parse
import argparse
import json
import threading
import time
from typing import Dict, Any, Tuple, List

lock = threading.Lock()

LAMPORT = 0
STORE: Dict[str, Tuple[Any, int, str]] = {}  
NODE_ID = ""
PEERS: List[str] = []

DELAY_RULES = {}



def lamport_tick_local() -> int:
    global LAMPORT
    with lock:
        LAMPORT += 1
        return LAMPORT


def lamport_on_receive(received_ts: int) -> int:
    global LAMPORT
    with lock:
        LAMPORT = max(LAMPORT, received_ts) + 1
        return LAMPORT


def get_lamport() -> int:
    with lock:
        return LAMPORT


def apply_lww(key: str, value: Any, ts: int, origin: str) -> bool:
    with lock:
        cur = STORE.get(key)
        if cur is None:
            STORE[key] = (value, ts, origin)
            return True

        _, cur_ts, cur_origin = cur
        if ts > cur_ts or (ts == cur_ts and origin > cur_origin):
            STORE[key] = (value, ts, origin)
            return True

        return False


def replicate_to_peers(key: str, value: Any, ts: int, origin: str):
    payload = json.dumps({
        "key": key,
        "value": value,
        "ts": ts,
        "origin": origin
    }).encode("utf-8")

    headers = {"Content-Type": "application/json"}

    for peer in PEERS:
        url = peer.rstrip("/") + "/replicate"

        delay = DELAY_RULES.get((NODE_ID, peer), 0)
        if delay > 0:
            print(f"[{NODE_ID}] delaying send to {peer} by {delay}s")
            time.sleep(delay)

        try:
            req = request.Request(url, data=payload, headers=headers, method="POST")
            with request.urlopen(req, timeout=2) as resp:
                resp.read()
        except Exception as e:
            print(f"[{NODE_ID}] WARN replicate failed to {peer}: {e}")



class Handler(BaseHTTPRequestHandler):

    def _send(self, code: int, obj: Dict[str, Any]):
        data = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/get"):
            qs = parse.urlparse(self.path).query
            params = parse.parse_qs(qs)
            key = params.get("key", [""])[0]

            with lock:
                cur = STORE.get(key)

            if cur is None:
                self._send(404, {"ok": False, "error": "not found", "lamport": get_lamport()})
            else:
                value, ts, origin = cur
                self._send(200, {
                    "ok": True,
                    "key": key,
                    "value": value,
                    "ts": ts,
                    "origin": origin,
                    "lamport": get_lamport()
                })
            return

        if self.path.startswith("/status"):
            with lock:
                snapshot = {
                    k: {"value": v, "ts": ts, "origin": o}
                    for k, (v, ts, o) in STORE.items()
                }
            self._send(200, {
                "ok": True,
                "node": NODE_ID,
                "lamport": get_lamport(),
                "peers": PEERS,
                "store": snapshot
            })
            return

        self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length).decode("utf-8"))

        if self.path == "/put":
            key = body.get("key")
            value = body.get("value")

            if not key:
                self._send(400, {"ok": False, "error": "key required"})
                return

            ts = lamport_tick_local()
            applied = apply_lww(key, value, ts, NODE_ID)

            print(f"[{NODE_ID}] PUT {key}={value} ts={ts} applied={applied}")

            threading.Thread(
                target=replicate_to_peers,
                args=(key, value, ts, NODE_ID),
                daemon=True
            ).start()

            self._send(200, {
                "ok": True,
                "key": key,
                "value": value,
                "ts": ts,
                "lamport": get_lamport()
            })
            return

        if self.path == "/replicate":
            key = body.get("key")
            value = body.get("value")
            ts = int(body.get("ts", 0))
            origin = body.get("origin")

            new_clock = lamport_on_receive(ts)
            applied = apply_lww(key, value, ts, origin)

            print(f"[{NODE_ID}] RECV {key}={value} ts={ts} from {origin} -> L={new_clock}")

            self._send(200, {
                "ok": True,
                "lamport": get_lamport(),
                "applied": applied
            })
            return

        self._send(404, {"ok": False, "error": "not found"})

    def log_message(self, *args):
        return



def main():
    global NODE_ID, PEERS, DELAY_RULES

    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", default="")
    args = parser.parse_args()

    NODE_ID = args.id
    PEERS = [p.strip() for p in args.peers.split(",") if p.strip()]

    if NODE_ID == "A":
        for peer in PEERS:
            if peer.endswith(":8002"):
                DELAY_RULES[("A", peer)] = 2.0

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"[{NODE_ID}] running on port {args.port}, peers={PEERS}")
    server.serve_forever()


if __name__ == "__main__":
    main()
