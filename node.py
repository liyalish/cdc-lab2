
"""Lab 2 - Parts 1 and 2: Lamport and Vector clocks."""

import json
import os
import time
import uuid
import threading
import urllib.request

from queue import Queue
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


# Node configuration
NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")


# Shared node state
lamport = 0
vector_clock = {}

messages = []
received_ids = set()

lock = threading.Lock()


# Outgoing queues
outboxes = {peer: Queue() for peer in PEERS}


def send_worker(peer):
    """Send messages to a peer and retry on failure."""

    while True:
        message = outboxes[peer].get()

        while True:
            try:
                data = json.dumps(message).encode()

                request = urllib.request.Request(
                    f"http://{peer}/receive",
                    data=data,
                    headers={
                        "Content-Type": "application/json"
                    },
                    method="POST"
                )

                with urllib.request.urlopen(
                    request, timeout=1
                ) as response:
                    if response.status == 200:
                        break

            except OSError:
                pass

            time.sleep(0.3)

        outboxes[peer].task_done()


def create_message(text):
    """Create a local message and broadcast it."""

    global lamport

    with lock:
        # Part 1: Lamport clock
        lamport += 1

        # Part 2: Vector clock
        vector_clock[NODE_ID] = (
            vector_clock.get(NODE_ID, 0) + 1
        )

        message = {
            "id": str(uuid.uuid4()),
            "text": text,
            "from": NODE_ID,
            "lamport": lamport,
            "vc": dict(vector_clock)
        }

        messages.append(message)
        received_ids.add(message["id"])

        for peer in PEERS:
            outboxes[peer].put(message)

    return message


def receive_message(message):
    """Receive a message and update both clocks."""

    global lamport

    with lock:
        message_id = message["id"]

        # Ignore duplicates
        if message_id in received_ids:
            return

        # Part 1: Update Lamport clock
        lamport = max(
            lamport, message["lamport"]
        ) + 1

        # Part 2: Merge vector clocks
        for node, counter in message["vc"].items():
            vector_clock[node] = max(
                vector_clock.get(node, 0),
                counter
            )

        # Receiving is also an event
        vector_clock[NODE_ID] = (
            vector_clock.get(NODE_ID, 0) + 1
        )

        received_ids.add(message_id)
        messages.append(message)


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()

        self.send_response(status)
        self.send_header(
            "Content-Type", "application/json"
        )
        self.send_header(
            "Content-Length", str(len(data))
        )
        self.end_headers()

        self.wfile.write(data)

    def body(self):
        length = int(
            self.headers.get("Content-Length", 0)
        )

        return json.loads(
            self.rfile.read(length) or "{}"
        )

    def do_GET(self):

        if self.path == "/health":
            return self.reply(
                200, {"node": NODE_ID}
            )

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(
                200, {"messages": result}
            )

        return self.reply(
            404, {"error": "not implemented"}
        )

    def do_POST(self):

        if self.path == "/say":
            data = self.body()

            if "text" not in data:
                return self.reply(
                    400, {"error": "text is required"}
                )

            message = create_message(data["text"])

            return self.reply(
                200, {"id": message["id"]}
            )

        if self.path == "/receive":
            message = self.body()

            receive_message(message)

            return self.reply(
                200, {"ok": True}
            )

        return self.reply(
            404, {"error": "not implemented"}
        )

    def do_PUT(self):
        return self.reply(
            404, {"error": "not implemented"}
        )

    def log_message(self, *args):
        pass


# Start background workers
for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()


# Start HTTP server
ThreadingHTTPServer(
    ("0.0.0.0", 8000), Handler
).serve_forever()
