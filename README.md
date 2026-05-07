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
python client.py --node localhost:50051 ping
```

Put a value:

```bash
python client.py --node localhost:50051 put name bob
```

Get a value from another node:

```bash
python client.py --node localhost:50052 get name
```

Delete a value:

```bash
python client.py --node localhost:50051 delete name
```

## Fault Handling Example

Stop node 2, then write to node 1:

```bash
python client.py --node localhost:50051 put game batman
```

The write still succeeds locally on node 1. The response reports that replication to node 2 failed.

## Notes

* Replication happens only when a write is received.
* Nodes do not automatically sync missed updates after reconnecting.
* Concurrent updates are resolved using Lamport clock, then `node_id` as a tie-breaker.
