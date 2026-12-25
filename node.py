import json
import os
import time
import threading
import queue
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

clock = 0
vector_clock = {NODE_ID: 0}
messages = []
received = set()
seen_counts = {}
pending = {}
store = {}
write_counters = {}
balance = 1000
snapshots = {}
transfers_seen = set()
lock = threading.Lock()
outboxes = {peer: queue.Queue() for peer in PEERS}


def before(a, b):
    nodes = a.keys() | b.keys()
    return (
        all(a.get(n, 0) <= b.get(n, 0) for n in nodes)
        and any(a.get(n, 0) < b.get(n, 0) for n in nodes)
    )


def merge_version(key, version):
    versions = store.get(key, [])

    for old in versions:
        if old["vc"] == version["vc"] or before(version["vc"], old["vc"]):
            return

    store[key] = [
        old for old in versions
        if not before(old["vc"], version["vc"])
    ] + [version]


def start_snapshot(sid):
    names = [peer.split(":")[0] for peer in PEERS]

    snapshots[sid] = {
        "balance": balance,
        "open": set(names),
        "in_flight": {name: [] for name in names}
    }

    for peer in PEERS:
        outboxes[peer].put({
            "kind": "marker",
            "id": sid,
            "from": NODE_ID
        })


def send_worker(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                data = json.dumps(message).encode()
                request = urllib.request.Request(
                    f"http://{peer}" + {"kv": "/replicate", "marker": "/marker", "transfer": "/receive_transfer"}.get(message.get("kind"), "/receive"),
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urllib.request.urlopen(request, timeout=1):
                    break

            except OSError:
                time.sleep(0.2)


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or "{}")
    def do_GET(self):
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})

        if self.path.startswith("/snapshot/"):
            sid = self.path.split("/")[-1]

            with lock:
                if sid not in snapshots:
                    return self.reply(404, {"error": "not found"})

                snap = snapshots[sid]

                return self.reply(200, {
                    "done": not snap["open"],
                    "balance": snap["balance"],
                    "in_flight": snap["in_flight"]
                })

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path.startswith("/kv/"):
            key = self.path[4:]
            with lock:
                versions = list(store.get(key, []))
            return self.reply(200, {"versions": versions})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global clock, balance

        if self.path == "/transfer":
            body = self.body()
            target = body["to"]
            amount = body["amount"]

            with lock:
                balance -= amount

                for peer in PEERS:
                    if peer.split(":")[0] == target:
                        outboxes[peer].put({
                            "kind": "transfer",
                            "id": uuid.uuid4().hex,
                            "from": NODE_ID,
                            "amount": amount
                        })

            return self.reply(200, {"ok": True})

        if self.path == "/receive_transfer":
            body = self.body()

            with lock:
                if body["id"] not in transfers_seen:
                    transfers_seen.add(body["id"])
                    balance += body["amount"]

                    for snap in snapshots.values():
                        if body["from"] in snap["open"]:
                            snap["in_flight"][body["from"]].append(
                                body["amount"]
                            )

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            sid = uuid.uuid4().hex

            with lock:
                start_snapshot(sid)

            return self.reply(200, {"id": sid})

        if self.path == "/marker":
            body = self.body()
            sid = body["id"]

            with lock:
                if sid not in snapshots:
                    start_snapshot(sid)

                snapshots[sid]["open"].discard(body["from"])

            return self.reply(200, {"ok": True})

        if self.path == "/replicate":
            body = self.body()

            with lock:
                merge_version(body["key"], body["version"])

            return self.reply(200, {"ok": True})

        if self.path == "/say":
            body = self.body()

            with lock:
                clock += 1
                vector_clock[NODE_ID] += 1
                message = {
                    "text": body["text"],
                    "from": NODE_ID,
                    "lamport": clock,
                    "vc": vector_clock.copy(),
                    "seen": seen_counts.copy()
                }

                messages.append(message)
                received.add((NODE_ID, clock))
                seen_counts[NODE_ID] = seen_counts.get(NODE_ID, 0) + 1

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()
            message_id = (message["from"], message["lamport"])

            with lock:
                if message_id not in received:
                    pending[message_id] = message

                changed = True

                while changed:
                    changed = False

                    for key, item in list(pending.items()):
                        ready = all(
                            seen_counts.get(node, 0) >= count
                            for node, count in item["seen"].items()
                        )

                        if ready:
                            clock = max(clock, item["lamport"]) + 1

                            for node, value in item["vc"].items():
                                vector_clock[node] = max(
                                    vector_clock.get(node, 0), value
                                )

                            vector_clock[NODE_ID] += 1

                            sender = item["from"]
                            seen_counts[sender] = seen_counts.get(sender, 0) + 1

                            messages.append(item)
                            received.add(key)
                            del pending[key]
                            changed = True

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            body = self.body()

            with lock:
                vc = dict(body.get("context", {}))

                counter = max(
                    write_counters.get(key, 0),
                    vc.get(NODE_ID, 0)
                ) + 1

                write_counters[key] = counter
                vc[NODE_ID] = counter

                version = {
                    "value": body["value"],
                    "vc": vc
                }

                merge_version(key, version)

                message = {
                    "kind": "kv",
                    "key": key,
                    "version": version
                }

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()