from __future__ import annotations
import argparse
import sys
from collections.abc import Callable, Sequence
from typing import Any
import grpc
import database_pb2
import database_pb2_grpc

RPC_TIMEOUT_SECONDS = 3

DEFAULT_NODES = (
    "localhost:50051",
    "localhost:50052",
    "localhost:50053",
    "localhost:50054",
    "localhost:50055",
)

def call_node(node_address: str, rpc: Callable[[database_pb2_grpc.DatabaseServiceStub], Any]) -> Any:
    with grpc.insecure_channel(node_address) as channel:
        return rpc(database_pb2_grpc.DatabaseServiceStub(channel))


def call_database(node_address: str | None, rpc: Callable[[database_pb2_grpc.DatabaseServiceStub], Any]) -> Any | None:
    nodes = (node_address,) if node_address else DEFAULT_NODES

    for node in nodes:
        try:
            return call_node(node, rpc)
        except grpc.RpcError as error:
            if node_address:
                print(f"Failed to connect to node {node}: {error.details()}", file=sys.stderr)
            continue

    print("No database node is available.", file=sys.stderr)
    return None


def put(node_address: str | None, key: str, value: str) -> None:
    response = call_database(
        node_address,
        lambda stub: stub.Put(
            database_pb2.PutRequest(key=key, value=value),
            timeout=RPC_TIMEOUT_SECONDS,
        ),
    )

    if response is None:
        return

    print("PUT operation")
    print(f"Success: {response.success}")
    print(f"Message: {response.message}")
    print(f"Clock: {response.clock}")


def get(node_address: str | None, key: str) -> None:
    response = call_database(
        node_address,
        lambda stub: stub.Get(
            database_pb2.GetRequest(key=key),
            timeout=RPC_TIMEOUT_SECONDS,
        ),
    )

    if response is None:
        return

    print("GET operation")
    print(f"Found: {response.found}")
    print(f"Message: {response.message}")

    if response.found:
        print(f"Key: {response.key}")
        print(f"Value: {response.value}")
        print(f"Value clock: {response.clock}")
        print(f"Origin node: {response.node_id}")


def delete(node_address: str | None, key: str) -> None:
    response = call_database(
        node_address,
        lambda stub: stub.Delete(
            database_pb2.DeleteRequest(key=key),
            timeout=RPC_TIMEOUT_SECONDS,
        ),
    )

    if response is None:
        return

    print("DELETE operation")
    print(f"Success: {response.success}")
    print(f"Message: {response.message}")
    print(f"Clock: {response.clock}")


def ping(node_address: str | None, client_id: str) -> None:
    response = call_database(
        node_address,
        lambda stub: stub.Ping(
            database_pb2.PingRequest(node_id=client_id),
            timeout=RPC_TIMEOUT_SECONDS,
        ),
    )

    if response is None:
        return

    print("PING operation")
    print(f"Alive: {response.alive}")
    print(f"Node: {response.node_id}")
    print(f"Clock: {response.clock}")
    print(f"Message: {response.message}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Distributed database client")

    parser.add_argument(
        "--node",
        default=None,
        help="Optional node address. Example: localhost:50051",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    put_parser = subparsers.add_parser("put", help="Create or update a key")
    put_parser.add_argument("key", help="Key")
    put_parser.add_argument("value", help="Value")
    put_parser.set_defaults(handler=lambda args: put(args.node, args.key, args.value))

    get_parser = subparsers.add_parser("get", help="Read a key")
    get_parser.add_argument("key", help="Key")
    get_parser.set_defaults(handler=lambda args: get(args.node, args.key))

    delete_parser = subparsers.add_parser("delete", help="Delete a key")
    delete_parser.add_argument("key", help="Key")
    delete_parser.set_defaults(handler=lambda args: delete(args.node, args.key))

    ping_parser = subparsers.add_parser("ping", help="Check node availability")
    ping_parser.add_argument(
        "--client-id",
        default="client",
        help="Client identifier",
    )
    ping_parser.set_defaults(handler=lambda args: ping(args.node, args.client_id))

    return parser


def main() -> None:
    args = build_parser().parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()