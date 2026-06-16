# Distributed Key-Value Database

A simple distributed key-value database built with Python and gRPC.

Each node stores data locally in JSON, replicates writes to peers, and uses Lamport clocks to order updates.

## Features

- `PUT`, `GET`, and `DELETE` operations
- Multi-node replication over gRPC
- Lamport logical clocks
- Last-write-wins conflict resolution
- JSON-based local persistence
- Basic handling for unavailable peers
- Persistent retry queue for failed replications
- Explicit node-to-node state synchronization

## Requirements

- Python 3.10+
- `grpcio`
- `grpcio-tools`

## Setup

Create and activate a virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate
```

Install dependencies inside of venv:

```bash
pip install -r requirements.txt
````

Generate the gRPC Python files (not needed if you downloaded the repo with database_pb2.py and database_pb2_grpc.py):

```bash
python -m grpc_tools.protoc \
  -I proto \
  --python_out=. \
  --grpc_python_out=. \
  proto/database.proto
```

This generates:

```txt
database_pb2.py
database_pb2_grpc.py
```

## Running Nodes

Start node 1:

```bash
python node.py --id node1 --port 50051 --peers localhost:50052
```

Start node 2 in another terminal:

```bash
python node.py --id node2 --port 50052 --peers localhost:50051
```

Each node stores its local data in:

```txt
data/<node_id>.json
```

## Client Usage

Ping a node:

```bash
python client.py --node adress ping
```

Put a value:

```bash
python client.py put key value
```

Delete a value:

```bash
python client.py delete key
```

Synchronize one node from another:

```bash
python client.py --node localhost:50052 sync-from localhost:50051
```

In this example, `node2` asks `node1` for its full state and merges the received
items using the same Lamport clock and `node_id` conflict rule used by normal
replication.

## Failure Recovery Test

This project now stores failed replications and retries them automatically.

Start only node 1:

```bash
python node.py --id node1 --port 50051 --peers localhost:50052
```

Write a value while node 2 is offline:

```bash
python client.py --node localhost:50051 put offline-test value1
```

Node 1 will apply the write locally and store the failed replication for retry.
Then start node 2 in another terminal:

```bash
python node.py --id node2 --port 50052 --peers localhost:50051
```

After a few seconds, node 1 should deliver the pending replication. Confirm from
node 2:

```bash
python client.py --node localhost:50052 get offline-test
```

Pending replications are stored in:

```txt
data/<node_id>_pending_replications.json
```

## Explicit Synchronization Test

Start two nodes without using each other as peers:

```bash
python node.py --id node1 --port 50051
python node.py --id node2 --port 50052
```

Write a value only on node 1:

```bash
python client.py --node localhost:50051 put manual-sync value2
```

At this point, node 2 does not know this key. Confirm:

```bash
python client.py --node localhost:50052 get manual-sync
```

Now synchronize node 2 from node 1:

```bash
python client.py --node localhost:50052 sync-from localhost:50051
```

Confirm that node 2 received the value:

```bash
python client.py --node localhost:50052 get manual-sync
```

## Benchmark

Run the benchmark script from the project root:

```bash
python benchmark.py
```

The script starts temporary nodes, runs the main test scenarios, prints a summary,
and writes the results to:

```txt
benchmark_results.csv
```

You can change the number of write operations used in the latency tests:

```bash
python benchmark.py --iterations 50
```

The benchmark covers:

* `single_node_put`: write latency with one node.
* `replicated_put_two_nodes`: write latency with two online nodes.
* `offline_peer_recovery`: write with one offline replica and automatic recovery time.
* `explicit_sync`: manual state synchronization between two nodes.

## Notes

* Almost all commands have a help menu with -h parameter
* Replication happens only when a write is received.
* Failed replications are retried automatically while the source node is running.
* A node that was offline can receive missed updates when the original node retries pending replications.
* A node can also request explicit synchronization from another node.
* Concurrent updates are resolved using Lamport clock, then `node_id` as a tie-breaker.
