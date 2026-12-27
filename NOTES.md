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

During our final code review, we discovered that the causal ordering implementation used a list of message IDs (`deps`) instead of per-node message counters (`seen`), as specified in the README. Although all tests passed, the dependency metadata grew with the number of messages.

We replaced the dependency list with per-node message counters, making the implementation more efficient and consistent with the assignment requirements. After the correction, all 14 automated tests passed.

Fix commit: https://github.com/liyalish/cdc-lab2/commit/0bf2fa71f27fb2c0256fc60d00eeb61c350d8042