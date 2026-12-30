import http.client
import json
import os
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

NODE_ID = os.environ.get("NODE_ID", "node-a")
raw_peers = os.environ.get("PEERS", "")

# parse PEERS env var (handles both "node-b:8000" and "node-b=node-b:8000")
PEERS = {}
for item in raw_peers.split(","):
    item = item.strip()
    if not item:
        continue
    if "=" in item:
        name, addr = item.split("=", 1)
        PEERS[name.strip()] = addr.strip()
    else:
        name = item.split(":", 1)[0]
        PEERS[name] = item


def vc_le(a, b):
    keys = set(a.keys()) | set(b.keys())
    return all(a.get(k, 0) <= b.get(k, 0) for k in keys)


def vc_after(a, b):
    # true if a strictly happened after b
    return vc_le(b, a) and a != b


def vc_max(a, b):
    keys = set(a.keys()) | set(b.keys())
    return {k: max(a.get(k, 0), b.get(k, 0)) for k in keys}


class Node:
    def __init__(self, node_id, peers):
        self.node_id = node_id
        self.peers = peers
        self.lock = threading.RLock()

        self.lamport = 0
        self.vc = {}
        self.msg_seq = 0
        self.log = []
        self.seen_ids = set()
        self.seen_counts = {}
        self.waiting = []  # messages held back for causal order

        self.kv = {}
        self.kv_counter = {}
        self.kv_seen_ids = set()

        self.balance = 1000
        self.tx_seq = 0
        self.done_txs = set()
        self.snapshots = {}

        self.outbox = {p: [] for p in peers}
        self.cv = threading.Condition(self.lock)

    def queue_send(self, kind, target, data):
        item = {
            "id": str(uuid.uuid4()),
            "kind": kind,
            "target": target,
            "data": data,
        }
        with self.cv:
            self.outbox[target].append(item)
            self.cv.notify_all()

    def _deliver_msg(self, msg):
        # update lamport and vector clocks only when actually delivered
        self.lamport = max(self.lamport, msg["lamport"]) + 1
        merged = vc_max(self.vc, msg["vc"])
        merged[self.node_id] = merged.get(self.node_id, 0) + 1
        self.vc = merged

        sender = msg["from"]
        self.seen_counts[sender] = self.seen_counts.get(sender, 0) + 1
        self.seen_ids.add(msg["id"])

        self.log.append({
            "text": msg["text"],
            "from": sender,
            "lamport": msg["lamport"],
            "vc": dict(msg["vc"]),
        })

    def _can_deliver(self, msg):
        seen = msg.get("seen", {})
        for node, count in seen.items():
            if self.seen_counts.get(node, 0) < count:
                return False
        return True

    def _check_waiting(self):
        changed = True
        while changed:
            changed = False
            still_waiting = []
            for msg in self.waiting:
                if msg["id"] in self.seen_ids:
                    continue
                if self._can_deliver(msg):
                    self._deliver_msg(msg)
                    changed = True
                else:
                    still_waiting.append(msg)
            self.waiting = still_waiting

    def say(self, text):
        with self.lock:
            self.lamport += 1
            self.msg_seq += 1
            self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1

            msg_vc = dict(self.vc)
            msg_seen = dict(self.seen_counts)  # BEFORE this message

            msg = {
                "id": f"{self.node_id}-chat-{self.msg_seq}",
                "text": text,
                "from": self.node_id,
                "lamport": self.lamport,
                "vc": msg_vc,
                "seen": msg_seen,
            }

            self.seen_ids.add(msg["id"])
            self.seen_counts[self.node_id] = msg_seen.get(self.node_id, 0) + 1
            self.log.append({
                "text": text,
                "from": self.node_id,
                "lamport": msg["lamport"],
                "vc": dict(msg_vc),
            })
            for p in self.peers:
                self.queue_send("chat", p, msg)
        return msg

    def handle_chat(self, msg):
        with self.lock:
            if msg["id"] in self.seen_ids:
                return
            if any(m["id"] == msg["id"] for m in self.waiting):
                return

            if self._can_deliver(msg):
                self._deliver_msg(msg)
                self._check_waiting()
            else:
                self.waiting.append(msg)

    def _apply_kv(self, key, ver):
        if ver["id"] in self.kv_seen_ids:
            return
        self.kv_seen_ids.add(ver["id"])

        current = self.kv.get(key, [])
        # remove versions that are older than the new one
        kept = [v for v in current if not vc_after(ver["vc"], v["vc"])]
        # add new one if nothing kept is newer than it
        if not any(vc_after(v["vc"], ver["vc"]) for v in kept):
            kept.append(ver)

        deduped = []
        seen_pairs = set()
        for v in kept:
            sig = (v["value"], tuple(sorted(v["vc"].items())))
            if sig not in seen_pairs:
                seen_pairs.add(sig)
                deduped.append(v)
        self.kv[key] = deduped

    def kv_put(self, key, value, context):
        with self.lock:
            ctx = dict(context or {})
            existing_max = max(
                (v["vc"].get(self.node_id, 0) for v in self.kv.get(key, [])),
                default=0,
            )
            next_num = max(
                ctx.get(self.node_id, 0),
                self.kv_counter.get(key, 0),
                existing_max,
            ) + 1
            self.kv_counter[key] = next_num

            new_vc = dict(ctx)
            new_vc[self.node_id] = next_num

            ver = {
                "id": f"{self.node_id}-kv-{key}-{next_num}-{uuid.uuid4().hex[:6]}",
                "value": value,
                "vc": new_vc,
            }
            self._apply_kv(key, ver)
            for p in self.peers:
                self.queue_send("kv", p, {"key": key, "version": ver})
        return ver

    def handle_kv(self, data):
        with self.lock:
            self._apply_kv(data["key"], data["version"])

    def kv_get(self, key):
        with self.lock:
            versions = [
                {"value": v["value"], "vc": dict(v["vc"])}
                for v in self.kv.get(key, [])
            ]
        return {"versions": versions}

    def transfer(self, to_node, amount):
        amount = int(amount)
        with self.lock:
            self.tx_seq += 1
            tx = {
                "id": f"{self.node_id}-tx-{self.tx_seq}",
                "from": self.node_id,
                "to": to_node,
                "amount": amount,
            }
            self.balance -= amount
            if to_node == self.node_id:
                self.handle_transfer(tx)
            else:
                self.queue_send("transfer", to_node, tx)
        return tx

    def handle_transfer(self, tx):
        with self.lock:
            if tx["id"] in self.done_txs:
                return
            self.done_txs.add(tx["id"])
            sender = tx["from"]
            amount = int(tx["amount"])
            self.balance += amount

            for snap in self.snapshots.values():
                if not snap["done"] and sender in snap["open"]:
                    snap["in_flight"][sender].append(amount)

    def _begin_snapshot(self, snap_id, from_peer=None):
        others = [p for p in self.peers if p != self.node_id]
        open_ch = set(others)
        if from_peer in open_ch:
            open_ch.remove(from_peer)

        self.snapshots[snap_id] = {
            "id": snap_id,
            "done": len(open_ch) == 0,
            "balance": self.balance,
            "in_flight": {p: [] for p in others},
            "open": open_ch,
        }
        for p in others:
            self.queue_send("marker", p, {"snap_id": snap_id, "from": self.node_id})

    def start_snapshot(self):
        snap_id = str(uuid.uuid4())
        with self.lock:
            self._begin_snapshot(snap_id, from_peer=None)
        return snap_id

    def handle_marker(self, data):
        snap_id = data["snap_id"]
        sender = data["from"]
        with self.lock:
            if snap_id not in self.snapshots:
                self._begin_snapshot(snap_id, from_peer=sender)
            else:
                snap = self.snapshots[snap_id]
                snap["open"].discard(sender)
                if not snap["open"]:
                    snap["done"] = True

    def get_snapshot(self, snap_id):
        with self.lock:
            snap = self.snapshots.get(snap_id)
            if not snap:
                return None
            return {
                "done": snap["done"],
                "balance": snap["balance"],
                "in_flight": {k: list(v) for k, v in snap["in_flight"].items()},
            }


node = Node(NODE_ID, PEERS)


def post_json(addr, path, body, timeout=1.0):
    url = f"http://{addr}{path}"
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status


def retry_worker(peer):
    queue = node.outbox[peer]
    while True:
        with node.cv:
            while not queue:
                node.cv.wait()
            item = queue[0]
        try:
            post_json(node.peers[peer], "/internal/" + item["kind"], item["data"])
        except (OSError, http.client.HTTPException):
            time.sleep(0.25)
            continue
        with node.cv:
            queue.pop(0)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _read_body(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length == 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw) if raw else {}

    def _reply(self, status, data):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path

        if path == "/health":
            self._reply(200, {"status": "ok"})
            return

        if path == "/log":
            with node.lock:
                msgs = [dict(m, vc=dict(m["vc"])) for m in node.log]
            self._reply(200, {"messages": msgs})
            return

        if path.startswith("/kv/"):
            key = path[4:]
            self._reply(200, node.kv_get(key))
            return

        if path == "/balance":
            with node.lock:
                bal = node.balance
            self._reply(200, {"balance": bal})
            return

        if path.startswith("/snapshot/"):
            snap_id = path[10:]
            res = node.get_snapshot(snap_id)
            if res is None:
                self._reply(404, {"error": "not found"})
            else:
                self._reply(200, res)
            return

        self._reply(404, {"error": "not found"})

    def do_PUT(self):
        path = urlparse(self.path).path
        body = self._read_body()
        if path.startswith("/kv/"):
            ver = node.kv_put(path[4:], body.get("value", ""), body.get("context", {}))
            self._reply(200, {"ok": True, "vc": ver["vc"]})
            return
        self._reply(404, {"error": "not found"})

    def do_POST(self):
        path = urlparse(self.path).path
        body = self._read_body()

        if path == "/say":
            msg = node.say(body.get("text", ""))
            self._reply(200, {"ok": True, "id": msg["id"]})
            return

        if path == "/transfer":
            tx = node.transfer(body["to"], body["amount"])
            self._reply(200, {"ok": True, "id": tx["id"]})
            return

        if path == "/snapshot":
            snap_id = node.start_snapshot()
            self._reply(200, {"id": snap_id})
            return

        if path == "/internal/chat":
            node.handle_chat(body)
            self._reply(200, {"ok": True})
            return

        if path == "/internal/kv":
            node.handle_kv(body)
            self._reply(200, {"ok": True})
            return

        if path == "/internal/transfer":
            node.handle_transfer(body)
            self._reply(200, {"ok": True})
            return

        if path == "/internal/marker":
            node.handle_marker(body)
            self._reply(200, {"ok": True})
            return

        self._reply(404, {"error": "not found"})


def main():
    for peer in node.peers:
        threading.Thread(target=retry_worker, args=(peer,), daemon=True).start()
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.daemon_threads = True
    server.serve_forever()


if __name__ == "__main__":
    main()
