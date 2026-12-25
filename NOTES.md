# Lab 2: Logical Clocks

**Student:** Nazifullah Hafizi
**Group:** IT-2408

## How to run my image

From the cloned repository, run:

```bash
export IMAGE=ghcr.io/nazifullah-hafizi/cdc-lab2:$(git rev-parse HEAD)
docker pull "$IMAGE"
docker compose up -d
```

## One design decision and why

I used background queues and retry mechanisms to deliver messages even when the network is disconnected. Lamport clocks and vector clocks help maintain message order and identify dependencies between events.

## One bug I had and how I fixed it

During Part 4, the storage tests failed because the required GET and replication endpoints were missing. I identified the problem from the test results and corrected the HTTP handlers. After the fix, all six Part 4 tests passed.

Fix commit:
https://github.com/Nazifullah-Hafizi/cdc-lab2/commit/b03679e

## Final results

All 14 tests passed successfully, including the optional Chandy-Lamport snapshot task. The Docker image was published and successfully downloaded without authentication.