<<<<<<< HEAD
import argparse
import json
import socket
from typing import Any, Dict, Iterable, List, Optional, Tuple
=======
import json
import socket
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9

HOST = "127.0.0.1"
PORT = 9000


<<<<<<< HEAD
def send_request(
    command: str,
    key: Optional[str] = None,
    value: Any = None,
    host: str = HOST,
    port: int = PORT,
    consistency: Optional[str] = None,
    timeout: float = 2.0,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {"cmd": command}
    if key is not None:
        payload["key"] = key
    if value is not None:
        payload["value"] = value
    if consistency is not None:
        payload["consistency"] = consistency

    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall((json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8"))
=======
def send_request(command: str, key: str, value=None, host: str = HOST, port: int = PORT):
    payload = {"cmd": command, "key": key}
    if value is not None:
        payload["value"] = value

    with socket.create_connection((host, port)) as sock:
        sock.sendall((json.dumps(payload) + "\n").encode("utf-8"))
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9

        response = b""
        while not response.endswith(b"\n"):
            chunk = sock.recv(4096)
            if not chunk:
                break
            response += chunk

        return json.loads(response.decode("utf-8"))


<<<<<<< HEAD
def send_with_failover(
    command: str,
    key: Optional[str],
    value: Any,
    nodes: Iterable[Tuple[str, int]],
    consistency: Optional[str] = None,
    timeout: float = 2.0,
) -> Dict[str, Any]:
    queue = list(nodes)
    tried: List[Tuple[str, int]] = []
    errors: List[str] = []
    last_response: Optional[Dict[str, Any]] = None

    while queue:
        host, port = queue.pop(0)
        if (host, port) in tried:
            continue
        tried.append((host, port))
        try:
            response = send_request(command, key, value, host, port, consistency, timeout)
        except OSError as exc:
            errors.append(f"{host}:{port} -> {exc}")
            continue

        if response.get("status") == "ERR" and response.get("msg") == "not leader":
            last_response = response
            leader_host = response.get("leader_host")
            leader_port = response.get("leader_port")
            if leader_host and leader_port:
                queue.insert(0, (leader_host, int(leader_port)))
            continue
        return response

    if last_response is not None:
        last_response["errors"] = errors
        return last_response
    return {"status": "ERROR", "message": "all nodes failed", "errors": errors}


def parse_nodes(value: str) -> List[Tuple[str, int]]:
    nodes: List[Tuple[str, int]] = []
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        host, port = item.split(":")
        nodes.append((host, int(port)))
    return nodes


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Client for the distributed KV store")
    parser.add_argument("cmd", choices=["PUT", "GET", "DEL", "ROLE"])
    parser.add_argument("key", nargs="?")
    parser.add_argument("value", nargs="?")
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--nodes", default="", help="comma-separated host:port list for failover")
    parser.add_argument("--consistency", choices=["strong", "eventual"], default=None)
    parser.add_argument("--timeout", type=float, default=2.0)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    nodes = parse_nodes(args.nodes) if args.nodes else [(args.host, args.port)]
    response = send_with_failover(
        args.cmd,
        args.key,
        args.value,
        nodes,
        consistency=args.consistency,
        timeout=args.timeout,
    )
    print(json.dumps(response, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
=======
if __name__ == "__main__":
    print(send_request("PUT", "x", "y", host=HOST, port=PORT))
    print(send_request("GET", "x", host=HOST, port=PORT))
    print(send_request("DEL", "x", host=HOST, port=PORT))
    print(send_request("GET", "x", host=HOST, port=PORT))
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9
