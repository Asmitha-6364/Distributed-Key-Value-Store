import argparse
import json
import os
import socket
import threading
from typing import Any, Dict, List, Optional

HOST = "127.0.0.1"
DEFAULT_PORT = 9000
DEFAULT_REPLICATION_PORT = 9100


class KVStore:
    def __init__(self, wal_path: str):
        self._data: Dict[str, Any] = {}
        self._lock = threading.Lock()
        self._wal_path = wal_path
        self._wal_file = open(self._wal_path, "a", encoding="utf-8")
        self.recover()

    def recover(self) -> None:
        if not os.path.exists(self._wal_path):
            return

        with open(self._wal_path, "r", encoding="utf-8") as wal:
            for line_number, line in enumerate(wal, start=1):
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise RuntimeError(f"Invalid WAL entry at line {line_number}: {exc}") from exc

                op = entry.get("op")
                if op == "PUT":
                    self._data[entry["key"]] = entry["value"]
                elif op == "DEL":
                    self._data.pop(entry["key"], None)
                else:
                    raise RuntimeError(f"Unsupported WAL op at line {line_number}: {op}")

    def apply_write(self, cmd: str, key: str, value: Optional[Any] = None) -> str:
        with self._lock:
            if cmd == "PUT":
                self._data[key] = value
                self._append_wal({"op": "PUT", "key": key, "value": value})
            elif cmd == "DEL":
                self._data.pop(key, None)
                self._append_wal({"op": "DEL", "key": key})
            else:
                raise ValueError(f"Unknown write command: {cmd}")
        return "OK"

    def get(self, key: str) -> Optional[Any]:
        with self._lock:
            return self._data.get(key)

    def _append_wal(self, entry: Dict[str, Any]) -> None:
        encoded = json.dumps(entry, separators=(",", ":")) + "\n"
        self._wal_file.write(encoded)
        self._wal_file.flush()
        os.fsync(self._wal_file.fileno())


def read_json_line(conn: socket.socket) -> Dict[str, Any]:
    data = b""
    while not data.endswith(b"\n"):
        chunk = conn.recv(4096)
        if not chunk:
            raise EOFError("Connection closed while reading request")
        data += chunk
    return json.loads(data.decode("utf-8").strip())


def write_json_line(conn: socket.socket, payload: Dict[str, Any]) -> None:
    conn.sendall((json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8"))


def handle_client(conn: socket.socket, store: KVStore, role: str, replication_sockets: Optional[List[socket.socket]] = None) -> None:
    try:
        while True:
            request = read_json_line(conn)
            cmd = request.get("cmd")

            if cmd == "PUT":
                if role == "leader":
                    status = store.apply_write("PUT", request["key"], request.get("value"))
                    if replication_sockets:
                        for replica in replication_sockets:
                            write_json_line(replica, request)
                            ack = read_json_line(replica)
                            if ack.get("status") != "ACK":
                                raise RuntimeError(f"Follower replication failed: {ack}")
                    response = {"status": status}
                else:
                    response = {"status": "ERR", "msg": "not leader"}
            elif cmd == "DEL":
                if role == "leader":
                    status = store.apply_write("DEL", request["key"])
                    if replication_sockets:
                        for replica in replication_sockets:
                            write_json_line(replica, request)
                            ack = read_json_line(replica)
                            if ack.get("status") != "ACK":
                                raise RuntimeError(f"Follower replication failed: {ack}")
                    response = {"status": status}
                else:
                    response = {"status": "ERR", "msg": "not leader"}
            elif cmd == "GET":
                value = store.get(request["key"])
                if value is None:
                    response = {"status": "NOT_FOUND"}
                else:
                    response = {"status": "OK", "value": value}
            else:
                response = {"status": "ERROR", "message": f"Unknown command: {cmd}"}

            write_json_line(conn, response)
    except Exception as exc:
        try:
            write_json_line(conn, {"status": "ERROR", "message": str(exc)})
        except OSError:
            pass
    finally:
        conn.close()


def handle_replication(conn: socket.socket, store: KVStore) -> None:
    try:
        while True:
            request = read_json_line(conn)
            cmd = request.get("cmd")
            if cmd not in {"PUT", "DEL"}:
                write_json_line(conn, {"status": "ACK"})
                continue
            store.apply_write(cmd, request["key"], request.get("value"))
            write_json_line(conn, {"status": "ACK"})
    except Exception as exc:
        try:
            write_json_line(conn, {"status": "ERROR", "message": str(exc)})
        except OSError:
            pass
    finally:
        conn.close()


def start_leader(host: str, port: int, followers: List[str], wal_path: str) -> None:
    store = KVStore(wal_path)

    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    client_socket.bind((host, port))
    client_socket.listen()

    replication_sockets: List[socket.socket] = []
    for entry in followers:
        follower_host, follower_port = entry.split(":")
        replica = socket.create_connection((follower_host, int(follower_port)))
        replication_sockets.append(replica)

    print(f"Leader listening on {host}:{port}")
    print(f"Connected to {len(replication_sockets)} follower replication sockets")

    try:
        while True:
            conn, addr = client_socket.accept()
            print(f"Accepted connection from {addr}")
            threading.Thread(target=handle_client, args=(conn, store, "leader", replication_sockets), daemon=True).start()
    except KeyboardInterrupt:
        print("\nShutting down leader.")
    finally:
        client_socket.close()
        for replica in replication_sockets:
            replica.close()


def start_follower(host: str, port: int, leader_host: str, leader_port: int, replication_port: int, wal_path: str) -> None:
    store = KVStore(wal_path)

    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    client_socket.bind((host, port))
    client_socket.listen()

    replication_listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    replication_listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    replication_listener.bind((host, replication_port))
    replication_listener.listen()

    print(f"Follower client listener on {host}:{port}")
    print(f"Follower replication listener on {host}:{replication_port}")

    def replication_accept_loop() -> None:
        while True:
            conn, addr = replication_listener.accept()
            print(f"Accepted replication connection from {addr}")
            threading.Thread(target=handle_replication, args=(conn, store), daemon=True).start()

    threading.Thread(target=replication_accept_loop, daemon=True).start()

    try:
        while True:
            conn, addr = client_socket.accept()
            print(f"Accepted client connection from {addr}")
            threading.Thread(target=handle_client, args=(conn, store, "follower"), daemon=True).start()
    except KeyboardInterrupt:
        print("\nShutting down follower.")
    finally:
        client_socket.close()
        replication_listener.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Threaded Python KV store with leader/follower replication")
    parser.add_argument("--role", choices=["leader", "follower"], required=True)
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--leader-host", default=HOST)
    parser.add_argument("--leader-port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--followers", default="")
    parser.add_argument("--replication-port", type=int, default=DEFAULT_REPLICATION_PORT)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    wal_path = f"{args.role}_{args.port}.wal"

    if args.role == "leader":
        followers = [item.strip() for item in args.followers.split(",") if item.strip()]
        start_leader(args.host, args.port, followers, wal_path)
    else:
        start_follower(args.host, args.port, args.leader_host, args.leader_port, args.replication_port, wal_path)


if __name__ == "__main__":
    main()
