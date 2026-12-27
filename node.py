
"""Lab 2: logical clocks, replicated store and snapshot."""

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
PEER_NAMES = [peer.split(":")[0] for peer in PEERS]


# Shared node state
lamport = 0
vector_clock = {}

messages = []
received_ids = set()

# Part 3: Messages waiting for their dependencies
pending_messages = {}

lock = threading.Lock()

# Part 4: replicated store
store = {}         # key -> list of {"value": ..., "vc": {...}}
key_counters = {}  # key -> last counter this node used for the key

# Part 6: bank account and snapshots
balance = 1000
snapshots = {}     # id -> what this node recorded
next_seq = {}      # peer -> number of the last item sent to it
last_seq = {}      # sender -> number of the last item handled from it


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


def send(peer, item):
    """Queue a store update, transfer or marker. Call with the lock held."""

    next_seq[peer] = next_seq.get(peer, 0) + 1

    outboxes[peer].put(
        {**item, "src": NODE_ID, "seq": next_seq[peer]}
    )


# ---------- Part 4: replicated store ----------

def covers(x, y):
    """True if clock x is equal to or after clock y."""

    return all(x.get(node, 0) >= count for node, count in y.items())


def add_version(key, new):
    """Keep every version that no other version is after."""

    versions = store.setdefault(key, [])

    if any(covers(old["vc"], new["vc"]) for old in versions):
        return

    store[key] = [
        old for old in versions
        if not covers(new["vc"], old["vc"])
    ] + [new]


def put_value(key, value, context):
    with lock:
        clock = dict(context)

        # Never use the same counter twice for a key
        counter = max(
            key_counters.get(key, 0), clock.get(NODE_ID, 0)
        ) + 1
        key_counters[key] = counter
        clock[NODE_ID] = counter

        version = {"value": value, "vc": clock}
        add_version(key, version)

        for peer in PEERS:
            send(peer, {"type": "kv", "key": key, "version": version})


# ---------- Part 6: Chandy-Lamport snapshot ----------

def transfer(to, amount):
    global balance

    with lock:
        balance -= amount

        send(
            PEERS[PEER_NAMES.index(to)],
            {"type": "transfer", "amount": amount}
        )


def record_state(snapshot_id):
    """Record own balance and send markers. Call with the lock held."""

    snapshots[snapshot_id] = {
        "balance": balance,
        "in_flight": {name: [] for name in PEER_NAMES},
        "waiting": set(PEER_NAMES)  # channels still being recorded
    }

    for peer in PEERS:
        send(peer, {"type": "marker", "id": snapshot_id})


def receive_item(item):
    """Handle a store update, transfer or marker exactly once."""

    global balance

    with lock:
        src = item["src"]

        # A retry after a lost answer arrives twice
        if item["seq"] <= last_seq.get(src, 0):
            return

        last_seq[src] = item["seq"]

        if item["type"] == "kv":
            add_version(item["key"], item["version"])

        elif item["type"] == "transfer":
            balance += item["amount"]

            for snapshot in snapshots.values():
                if src in snapshot["waiting"]:
                    snapshot["in_flight"][src].append(item["amount"])

        elif item["type"] == "marker":
            if item["id"] not in snapshots:
                record_state(item["id"])

            # Nothing more from src belongs to this snapshot
            snapshots[item["id"]]["waiting"].discard(src)

def seen_counts():
    counts = {}

    for message in messages:
        sender = message["from"]
        counts[sender] = counts.get(sender, 0) + 1

    return counts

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

        # Part 3: Record causal dependencies
        message = {
            "id": str(uuid.uuid4()),
            "text": text,
            "from": NODE_ID,
            "lamport": lamport,
            "vc": dict(vector_clock),
            "seen": seen_counts()
        }

        messages.append(message)
        received_ids.add(message["id"])

        for peer in PEERS:
            outboxes[peer].put(message)

    return message


def can_deliver(message):
    """Check whether all causal dependencies are present."""

    local_seen = seen_counts()

    return all(
        local_seen.get(node, 0) >= count
        for node, count in message["seen"].items()
    )


def deliver_message(message):
    """Deliver a message and update both clocks."""

    global lamport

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

    received_ids.add(message["id"])
    messages.append(message)


def process_pending():
    """Deliver buffered messages when dependencies arrive."""

    while True:
        progress = False

        for message_id, message in list(
            pending_messages.items()
        ):
            if can_deliver(message):

                deliver_message(message)

                del pending_messages[message_id]

                progress = True

        if not progress:
            break


def receive_message(message):
    """Receive a message and enforce causal order."""

    with lock:
        message_id = message["id"]

        # Ignore already delivered messages
        if message_id in received_ids:
            return

        # Ignore messages already in the buffer
        if message_id in pending_messages:
            return

        # Part 3: Check causal dependencies
        if can_deliver(message):

            deliver_message(message)

            # New dependencies may unblock other messages
            process_pending()

        else:
            # Wait until missing dependencies arrive
            pending_messages[message_id] = message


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

        if self.path.startswith("/kv/"):
            key = self.path[len("/kv/"):]

            with lock:
                versions = list(store.get(key, []))

            return self.reply(
                200, {"versions": versions}
            )

        if self.path == "/balance":
            with lock:
                result = balance

            return self.reply(
                200, {"balance": result}
            )

        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path[len("/snapshot/"):]

            with lock:
                snapshot = snapshots.get(snapshot_id)

                if snapshot:
                    result = {
                        "done": not snapshot["waiting"],
                        "balance": snapshot["balance"],
                        "in_flight": {
                            name: list(amounts)
                            for name, amounts
                            in snapshot["in_flight"].items()
                        }
                    }

            if not snapshot:
                return self.reply(
                    404, {"error": "unknown snapshot"}
                )

            return self.reply(200, result)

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

        if self.path == "/transfer":
            data = self.body()

            if data.get("to") not in PEER_NAMES:
                return self.reply(
                    400, {"error": "unknown node"}
                )

            transfer(data["to"], data["amount"])

            return self.reply(
                200, {"ok": True}
            )

        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())

            with lock:
                record_state(snapshot_id)

            return self.reply(
                200, {"id": snapshot_id}
            )

        if self.path == "/receive":
            message = self.body()

            # Chat messages have no "type"
            if "type" in message:
                receive_item(message)
            else:
                receive_message(message)

            return self.reply(
                200, {"ok": True}
            )

        return self.reply(
            404, {"error": "not implemented"}
        )

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            data = self.body()

            put_value(
                self.path[len("/kv/"):],
                data["value"],
                data.get("context", {})
            )

            return self.reply(
                200, {"ok": True}
            )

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
