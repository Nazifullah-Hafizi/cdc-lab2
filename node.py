import json
import os
import time
import threading
import queue
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

clock = 0
vector_clock = {NODE_ID: 0}
messages = []
received = set()
lock = threading.Lock()
outboxes = {peer: queue.Queue() for peer in PEERS}


def send_worker(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                data = json.dumps(message).encode()
                request = urllib.request.Request(
                    f"http://{peer}/receive",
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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global clock

        if self.path == "/say":
            body = self.body()

            with lock:
                clock += 1
                vector_clock[NODE_ID] += 1
                message = {
                    "text": body["text"],
                    "from": NODE_ID,
                    "lamport": clock,
                    "vc": vector_clock.copy()
                }

                messages.append(message)
                received.add((NODE_ID, clock))

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()
            message_id = (message["from"], message["lamport"])

            with lock:
                if message_id not in received:
                    clock = max(clock, message["lamport"]) + 1

                    for node, value in message["vc"].items():
                        vector_clock[node] = max(
                            vector_clock.get(node, 0), value
                        )

                    vector_clock[NODE_ID] += 1
                    received.add(message_id)
                    messages.append(message)

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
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