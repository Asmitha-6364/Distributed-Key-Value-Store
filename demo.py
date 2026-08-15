import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Tuple

from client import send_request, send_with_failover

HOST = "127.0.0.1"
NODES: List[Tuple[str, int]] = [(HOST, 9000), (HOST, 9001), (HOST, 9002)]


def start_node(node_id: int, role: str, client_port: int, replication_port: int, peers: str) -> subprocess.Popen:
    wal_path = Path(f"demo_node_{node_id}.wal")
    if wal_path.exists():
        wal_path.unlink()

    return subprocess.Popen(
        [
            sys.executable,
            "server.py",
            "--role",
            role,
            "--node-id",
            str(node_id),
            "--port",
            str(client_port),
            "--replication-port",
            str(replication_port),
            "--peers",
            peers,
            "--wal-path",
            str(wal_path),
            "--strong-acks",
            "majority",
            "--replication-timeout",
            "0.5",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def wait_for_node(port: int, timeout: float = 5.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            send_request("ROLE", host=HOST, port=port, timeout=0.5)
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"node on port {port} did not start")


def wait_for_leader(ports: List[int], timeout: float = 8.0) -> Dict:
    deadline = time.time() + timeout
    last_response: Dict = {}
    while time.time() < deadline:
        for port in ports:
            try:
                response = send_request("ROLE", host=HOST, port=port, timeout=0.5)
            except OSError:
                continue
            last_response = response
            if response.get("role") == "leader":
                return response
        time.sleep(0.2)
    raise RuntimeError(f"no leader elected; last response was {last_response}")


def print_response(label: str, response: Dict) -> None:
    print(f"\n{label}")
    print(json.dumps(response, indent=2, sort_keys=True))


def main() -> None:
    processes: List[subprocess.Popen] = []
    try:
        processes.append(
            start_node(
                1,
                "leader",
                9000,
                9100,
                "2:127.0.0.1:9001:9101,3:127.0.0.1:9002:9102",
            )
        )
        processes.append(
            start_node(
                2,
                "follower",
                9001,
                9101,
                "1:127.0.0.1:9000:9100,3:127.0.0.1:9002:9102",
            )
        )
        processes.append(
            start_node(
                3,
                "follower",
                9002,
                9102,
                "1:127.0.0.1:9000:9100,2:127.0.0.1:9001:9101",
            )
        )

        for _, port in NODES:
            wait_for_node(port)
        time.sleep(2.0)

        print_response(
            "Strong write through node 1",
            send_with_failover("PUT", "demo", "before_failover", NODES, consistency="strong"),
        )
        print_response("Read from follower node 2", send_request("GET", "demo", host=HOST, port=9001))

        print("\nKilling node 1 leader and waiting for election...")
        processes[0].terminate()
        processes[0].wait(timeout=5)
        elected = wait_for_leader([9001, 9002])
        print_response("Elected leader", elected)

        print_response("Node 2 role", send_request("ROLE", host=HOST, port=9001))
        print_response("Node 3 role", send_request("ROLE", host=HOST, port=9002))
        print_response(
            "Strong write with failover",
            send_with_failover("PUT", "demo", "after_failover", NODES, consistency="strong"),
        )
        print_response("Read from node 2", send_request("GET", "demo", host=HOST, port=9001))
        print_response("Read from node 3", send_request("GET", "demo", host=HOST, port=9002))
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()

        for path in Path(".").glob("demo_node_*.wal"):
            try:
                os.remove(path)
            except OSError:
                pass


if __name__ == "__main__":
    main()
