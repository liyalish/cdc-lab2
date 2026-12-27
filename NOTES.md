# Notes

Team: Aliya Saidulla, Arina Auber

**How to run my image:**

Download the published Docker image:

```bash
docker pull ghcr.io/liyalish/cdc-lab2:c2415dbe6b7809ce0134b6db45db3b44c7f1bc4a
```

Run a single node:

```bash
docker run --rm -p 8000:8000 -e NODE_ID=node-a -e PEERS=node-b:8000,node-c:8000 ghcr.io/liyalish/cdc-lab2:c2415dbe6b7809ce0134b6db45db3b44c7f1bc4a
```

To build and run the complete three-node cluster from the repository:

```bash
docker compose up -d --build
```

To run all automated tests:

```bash
./test.sh
```

All 14 automated tests passed locally. The Docker image was successfully published to GitHub Container Registry and made public.

**One design decision and why:**

We decided to use separate FIFO outgoing queues for each peer with automatic retries. This allows nodes to continue accepting local operations even during network partitions. When the connection is restored, queued messages can be delivered. This approach improves reliability and prevents unavailable peers from blocking local operations.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During Part 1, all three tests initially failed because the POST /say endpoint returned HTTP 404. We found the problem by examining the pytest error output. We fixed it by implementing the required HTTP endpoints, Lamport clock updates, message creation, and message broadcasting. After the fix, all three Part 1 tests passed.

Fix commit: https://github.com/liyalish/cdc-lab2/commit/c40d433