import argparse
from concurrent import futures
from typing import Sequence
import grpc
import database_pb2
import database_pb2_grpc
from lamport import LamportClock
from storage import JsonStorage


class DatabaseNode(database_pb2_grpc.DatabaseServiceServicer):
    REPLICATION_TIMEOUT_SECONDS = 3

    def __init__(self, node_id: str, peers: Sequence[str]):
        self.node_id = node_id
        self.peers = list(peers)
        self.clock = LamportClock()
        self.storage = JsonStorage(node_id)

        print(f"[{self.node_id}] Node started.")
        print(f"[{self.node_id}] Configured peers: {self.peers}")

    def Put(self, request, context):
        clock = self.clock.tick()

        self.storage.put(
            key=request.key,
            value=request.value,
            clock=clock,
            origin_node_id=self.node_id,
        )

        successes, failures = self._replicate(
            operation="PUT",
            key=request.key,
            value=request.value,
            clock=clock,
        )

        message = self._replication_message("PUT", successes, failures)

        return database_pb2.OperationResponse(
            success=True,
            message=message,
            clock=clock,
            node_id=self.node_id,
        )

    def Get(self, request, context):
        clock = self.clock.tick()
        item = self.storage.get(request.key)

        if item is None:
            return database_pb2.GetResponse(
                found=False,
                key=request.key,
                value="",
                clock=clock,
                node_id=self.node_id,
                message=f"Key '{request.key}' not found on {self.node_id}.",
            )

        return database_pb2.GetResponse(
            found=True,
            key=request.key,
            value=item["value"],
            clock=item["clock"],
            node_id=item["node_id"],
            message=f"Key '{request.key}' found on {self.node_id}.",
        )

    def Delete(self, request, context):
        clock = self.clock.tick()

        self.storage.delete(
            key=request.key,
            clock=clock,
            origin_node_id=self.node_id,
        )

        successes, failures = self._replicate(
            operation="DELETE",
            key=request.key,
            value="",
            clock=clock,
        )

        message = self._replication_message("DELETE", successes, failures)

        return database_pb2.OperationResponse(
            success=True,
            message=message,
            clock=clock,
            node_id=self.node_id,
        )

    def Replicate(self, request, context):
        local_clock = self.clock.update(request.clock)
        operation = request.operation.upper()

        if operation == "PUT":
            applied = self.storage.put(
                key=request.key,
                value=request.value,
                clock=request.clock,
                origin_node_id=request.origin_node_id,
            )
        elif operation == "DELETE":
            applied = self.storage.delete(
                key=request.key,
                clock=request.clock,
                origin_node_id=request.origin_node_id,
            )
        else:
            return database_pb2.OperationResponse(
                success=False,
                message=f"Invalid replication operation: {request.operation}.",
                clock=local_clock,
                node_id=self.node_id,
            )

        message = (
            f"Replication {operation} applied on {self.node_id}."
            if applied
            else f"Replication {operation} ignored on {self.node_id}; a newer version already exists."
        )

        return database_pb2.OperationResponse(
            success=True,
            message=message,
            clock=local_clock,
            node_id=self.node_id,
        )

    def Ping(self, request, context):
        clock = self.clock.tick()

        return database_pb2.PingResponse(
            alive=True,
            node_id=self.node_id,
            clock=clock,
            message=f"{self.node_id} is alive.",
        )

    def _replicate(self, operation: str, key: str, value: str, clock: int):
        if not self.peers:
            return [], []

        with futures.ThreadPoolExecutor(max_workers=len(self.peers)) as executor:
            results = executor.map(
                lambda peer: self._replicate_to_peer(peer, operation, key, value, clock),
                self.peers,
            )

        successes = []
        failures = []

        for peer, success in results:
            if success:
                successes.append(peer)
            else:
                failures.append(peer)

        return successes, failures

    def _replicate_to_peer(
        self,
        peer: str,
        operation: str,
        key: str,
        value: str,
        clock: int,
    ):
        try:
            with grpc.insecure_channel(peer) as channel:
                stub = database_pb2_grpc.DatabaseServiceStub(channel)
                response = stub.Replicate(
                    database_pb2.ReplicationRequest(
                        operation=operation,
                        key=key,
                        value=value,
                        clock=clock,
                        origin_node_id=self.node_id,
                    ),
                    timeout=self.REPLICATION_TIMEOUT_SECONDS,
                )

            return peer, response.success
        except grpc.RpcError:
            return peer, False

    def _replication_message(self, operation: str, successes: list[str], failures: list[str]):
        message = f"{operation} applied on {self.node_id}. Successful replicas: {successes}."

        if failures:
            message += f" Failed replicas: {failures}."

        return message


def serve(node_id: str, port: int, peers: Sequence[str]):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))

    database_pb2_grpc.add_DatabaseServiceServicer_to_server(
        DatabaseNode(node_id=node_id, peers=peers),
        server,
    )

    server.add_insecure_port(f"[::]:{port}")
    server.start()

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        server.stop(0)


def main():
    parser = argparse.ArgumentParser(description="Distributed database node")

    parser.add_argument(
        "--id",
        required=True,
        help="Node identifier. Example: node1",
    )

    parser.add_argument(
        "--port",
        required=True,
        type=int,
        help="Port used by this node. Example: 50051",
    )

    parser.add_argument(
        "--peers",
        nargs="*",
        default=[],
        help="Other nodes. Example: localhost:50052 localhost:50053",
    )

    args = parser.parse_args()

    serve(
        node_id=args.id,
        port=args.port,
        peers=args.peers,
    )


if __name__ == "__main__":
    main()