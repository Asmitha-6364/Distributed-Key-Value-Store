import argparse
import json
import os
import socket
import threading
<<<<<<< HEAD
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
=======
from typing import Any, Dict, List, Optional
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9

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

<<<<<<< HEAD
    def close(self) -> None:
        self._wal_file.close()

=======
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9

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


<<<<<<< HEAD
def parse_peer(entry: str) -> "Peer":
    parts = entry.split(":")
    if len(parts) == 4:
        node_id, host, client_port, replication_port = parts
        return Peer(int(node_id), host, int(client_port), int(replication_port))
    if len(parts) == 2:
        host, replication_port = parts
        port = int(replication_port)
        return Peer(port, host, port, port)
    raise argparse.ArgumentTypeError(
        "peers must use id:host:client_port:replication_port or host:replication_port"
    )


def select_election_winner(candidate_ids: List[int]) -> int:
    if not candidate_ids:
        raise ValueError("election needs at least one candidate")
    return max(candidate_ids)


@dataclass(frozen=True)
class Peer:
    node_id: int
    host: str
    client_port: int
    replication_port: int


class ReplicationConnection:
    def __init__(self, peer: Peer, timeout: float):
        self.peer = peer
        self.timeout = timeout
        self._sock: Optional[socket.socket] = None
        self._lock = threading.Lock()

    def send(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            sock = self._connect()
            try:
                sock.settimeout(self.timeout)
                write_json_line(sock, payload)
                return read_json_line(sock)
            except OSError:
                self.close()
                raise

    def _connect(self) -> socket.socket:
        if self._sock is None:
            self._sock = socket.create_connection(
                (self.peer.host, self.peer.replication_port),
                timeout=self.timeout,
            )
        return self._sock

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            finally:
                self._sock = None


class KVNode:
    def __init__(
        self,
        node_id: int,
        role: str,
        host: str,
        client_port: int,
        replication_port: int,
        peers: List[Peer],
        wal_path: str,
        heartbeat_interval: float,
        election_timeout: float,
        replication_timeout: float,
        strong_acks: str,
    ):
        self.node_id = node_id
        self.host = host
        self.client_port = client_port
        self.replication_port = replication_port
        self.peers = peers
        self.store = KVStore(wal_path)
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout = election_timeout
        self.replication_timeout = replication_timeout
        self.strong_acks = strong_acks

        self._state_lock = threading.Lock()
        self._stop = threading.Event()
        self._role = role
        self._current_term = 0
        self._leader: Optional[Peer] = None
        self._last_heartbeat = time.time()
        self._election_in_progress = False
        self._replication_connections: Dict[int, ReplicationConnection] = {}

        if role == "leader":
            self._leader = self.self_peer()
            self._current_term = 1
            self._prepare_leader_connections()

    def self_peer(self) -> Peer:
        return Peer(self.node_id, self.host, self.client_port, self.replication_port)

    def start(self) -> None:
        client_socket = self._bind_listener(self.client_port)
        replication_socket = self._bind_listener(self.replication_port)

        threading.Thread(
            target=self._accept_loop,
            args=(client_socket, self._handle_client_connection, "client"),
            daemon=True,
        ).start()
        threading.Thread(
            target=self._accept_loop,
            args=(replication_socket, self._handle_replication_connection, "replication"),
            daemon=True,
        ).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._election_watch_loop, daemon=True).start()

        print(
            f"Node {self.node_id} started as {self.role} "
            f"(client={self.host}:{self.client_port}, replication={self.host}:{self.replication_port})"
        )

        try:
            while not self._stop.is_set():
                time.sleep(0.2)
        except KeyboardInterrupt:
            print("\nShutting down node.")
        finally:
            self._stop.set()
            client_socket.close()
            replication_socket.close()
            for connection in self._replication_connections.values():
                connection.close()
            self.store.close()

    @property
    def role(self) -> str:
        with self._state_lock:
            return self._role

    @property
    def current_term(self) -> int:
        with self._state_lock:
            return self._current_term

    def _bind_listener(self, port: int) -> socket.socket:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, port))
        listener.listen()
        return listener

    def _accept_loop(self, listener: socket.socket, handler, label: str) -> None:
        while not self._stop.is_set():
            try:
                conn, addr = listener.accept()
            except OSError:
                break
            print(f"Node {self.node_id} accepted {label} connection from {addr}")
            threading.Thread(target=handler, args=(conn,), daemon=True).start()

    def _handle_client_connection(self, conn: socket.socket) -> None:
        try:
            while True:
                request = read_json_line(conn)
                response = self.handle_client_request(request)
                write_json_line(conn, response)
        except Exception as exc:
            try:
                write_json_line(conn, {"status": "ERROR", "message": str(exc)})
            except OSError:
                pass
        finally:
            conn.close()

    def handle_client_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        cmd = request.get("cmd")
        if cmd in {"PUT", "DEL"}:
            return self._handle_client_write(request)
        if cmd == "GET":
            value = self.store.get(request["key"])
            if value is None:
                return {"status": "NOT_FOUND", **self._leader_hint()}
            return {"status": "OK", "value": value, **self._leader_hint()}
        if cmd == "ROLE":
            return self._status_response()
        return {"status": "ERROR", "message": f"Unknown command: {cmd}"}

    def _handle_client_write(self, request: Dict[str, Any]) -> Dict[str, Any]:
        if self.role != "leader":
            return {"status": "ERR", "msg": "not leader", **self._leader_hint()}

        consistency = request.get("consistency", "strong")
        if consistency not in {"strong", "eventual"}:
            return {"status": "ERROR", "message": "consistency must be strong or eventual"}

        cmd = request["cmd"]
        key = request["key"]
        value = request.get("value")
        with self._state_lock:
            term = self._current_term

        status = self.store.apply_write(cmd, key, value)
        replication_request = {
            "cmd": cmd,
            "key": key,
            "term": term,
            "leader_id": self.node_id,
            "leader_host": self.host,
            "leader_client_port": self.client_port,
            "leader_replication_port": self.replication_port,
        }
        if cmd == "PUT":
            replication_request["value"] = value

        if consistency == "eventual":
            threading.Thread(
                target=self._replicate_eventually,
                args=(replication_request,),
                daemon=True,
            ).start()
            return {"status": status, "consistency": "eventual", "term": term}

        ok, details = self._replicate_strong(replication_request)
        if ok:
            return {
                "status": status,
                "consistency": "strong",
                "acks": details["acks"],
                "required_acks": details["required_acks"],
                "term": term,
            }
        return {
            "status": "ERROR",
            "message": "not enough follower acknowledgements",
            **details,
        }

    def _replicate_strong(self, request: Dict[str, Any]) -> Tuple[bool, Dict[str, Any]]:
        required_acks = self._required_follower_acks()
        acks = 0
        failures: List[Dict[str, Any]] = []

        for peer in self.peers:
            try:
                response = self._send_to_peer(peer, request)
                if response.get("status") == "ACK":
                    acks += 1
                else:
                    failures.append({"node_id": peer.node_id, "response": response})
                    self._observe_higher_term(response)
            except OSError as exc:
                failures.append({"node_id": peer.node_id, "error": str(exc)})

        return acks >= required_acks, {
            "acks": acks,
            "required_acks": required_acks,
            "failures": failures,
        }

    def _replicate_eventually(self, request: Dict[str, Any]) -> None:
        for peer in self.peers:
            try:
                response = self._send_to_peer(peer, request)
                if response.get("status") != "ACK":
                    self._observe_higher_term(response)
                    print(f"Node {self.node_id}: eventual replication to {peer.node_id} failed: {response}")
            except OSError as exc:
                print(f"Node {self.node_id}: eventual replication to {peer.node_id} failed: {exc}")

    def _required_follower_acks(self) -> int:
        if not self.peers:
            return 0
        if self.strong_acks == "majority":
            cluster_size = len(self.peers) + 1
            required_nodes = (cluster_size // 2) + 1
            return max(0, required_nodes - 1)
        return len(self.peers)

    def _send_to_peer(self, peer: Peer, request: Dict[str, Any]) -> Dict[str, Any]:
        if peer.node_id not in self._replication_connections:
            self._replication_connections[peer.node_id] = ReplicationConnection(peer, self.replication_timeout)
        return self._replication_connections[peer.node_id].send(request)

    def _handle_replication_connection(self, conn: socket.socket) -> None:
        try:
            while True:
                request = read_json_line(conn)
                response = self.handle_replication_request(request)
                write_json_line(conn, response)
        except Exception as exc:
            try:
                write_json_line(conn, {"status": "ERROR", "message": str(exc)})
            except OSError:
                pass
        finally:
            conn.close()

    def handle_replication_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        cmd = request.get("cmd")
        incoming_term = int(request.get("term", 0))

        if incoming_term < self.current_term:
            return {
                "status": "ERR",
                "message": "stale term",
                "term": self.current_term,
                "node_id": self.node_id,
            }

        if cmd == "PING":
            return self._handle_ping(request, incoming_term)
        if cmd == "ELECTION":
            return self._handle_election(request, incoming_term)
        if cmd == "COORDINATOR":
            return self._handle_coordinator(request, incoming_term)
        if cmd in {"PUT", "DEL"}:
            return self._handle_replicated_write(request, incoming_term)

        return {"status": "ACK", "term": self.current_term, "node_id": self.node_id}

    def _handle_ping(self, request: Dict[str, Any], incoming_term: int) -> Dict[str, Any]:
        leader_id = int(request["leader_id"])
        leader = self._peer_from_request(request, "leader")
        with self._state_lock:
            self._current_term = max(self._current_term, incoming_term)
            if leader_id != self.node_id:
                self._role = "follower"
                self._leader = leader
            self._last_heartbeat = time.time()
            self._election_in_progress = False
        return {"status": "ACK", "term": self.current_term, "node_id": self.node_id}

    def _handle_election(self, request: Dict[str, Any], incoming_term: int) -> Dict[str, Any]:
        candidate_id = int(request["node_id"])
        candidate = self._peer_from_request(request, "candidate")
        should_counter_elect = False
        with self._state_lock:
            if incoming_term > self._current_term:
                self._current_term = incoming_term
            self._role = "follower"
            self._leader = None
            self._last_heartbeat = time.time()
            if candidate_id == self.node_id:
                self._leader = candidate
            elif self.node_id > candidate_id and not self._election_in_progress:
                self._election_in_progress = True
                should_counter_elect = True
        if should_counter_elect:
            threading.Thread(target=self._trigger_election, daemon=True).start()
        return {
            "status": "ACK",
            "term": self.current_term,
            "node_id": self.node_id,
            "candidate_id": candidate_id,
        }

    def _handle_coordinator(self, request: Dict[str, Any], incoming_term: int) -> Dict[str, Any]:
        leader_id = int(request["leader_id"])
        leader = self._peer_from_request(request, "leader")
        with self._state_lock:
            self._current_term = max(self._current_term, incoming_term)
            if leader_id == self.node_id:
                self._role = "leader"
                self._leader = self.self_peer()
                self._prepare_leader_connections()
            else:
                self._role = "follower"
                self._leader = leader
            self._last_heartbeat = time.time()
            self._election_in_progress = False
        return {"status": "ACK", "term": self.current_term, "node_id": self.node_id}

    def _handle_replicated_write(self, request: Dict[str, Any], incoming_term: int) -> Dict[str, Any]:
        leader = self._peer_from_request(request, "leader")
        with self._state_lock:
            self._current_term = max(self._current_term, incoming_term)
            self._role = "follower"
            self._leader = leader
            self._last_heartbeat = time.time()

        cmd = request["cmd"]
        self.store.apply_write(cmd, request["key"], request.get("value"))
        return {"status": "ACK", "term": self.current_term, "node_id": self.node_id}

    def _peer_from_request(self, request: Dict[str, Any], prefix: str) -> Peer:
        node_id = int(request[f"{prefix}_id"])
        host = request.get(f"{prefix}_host", self.host)
        client_port = int(request.get(f"{prefix}_client_port", self.client_port))
        replication_port = int(request.get(f"{prefix}_replication_port", self.replication_port))
        return Peer(node_id, host, client_port, replication_port)

    def _heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            if self.role == "leader":
                with self._state_lock:
                    term = self._current_term
                heartbeat = {
                    "cmd": "PING",
                    "term": term,
                    "leader_id": self.node_id,
                    "leader_host": self.host,
                    "leader_client_port": self.client_port,
                    "leader_replication_port": self.replication_port,
                }
                for peer in self.peers:
                    try:
                        response = self._send_to_peer(peer, heartbeat)
                        self._observe_higher_term(response)
                    except OSError as exc:
                        print(f"Node {self.node_id}: heartbeat to {peer.node_id} failed: {exc}")
            time.sleep(self.heartbeat_interval)

    def _election_watch_loop(self) -> None:
        while not self._stop.is_set():
            time.sleep(0.2)
            with self._state_lock:
                should_trigger = (
                    self._role != "leader"
                    and not self._election_in_progress
                    and time.time() - self._last_heartbeat > self.election_timeout
                )
                if should_trigger:
                    self._election_in_progress = True
            if should_trigger:
                threading.Thread(target=self._trigger_election, daemon=True).start()

    def _trigger_election(self) -> None:
        with self._state_lock:
            self._current_term += 1
            term = self._current_term
        print(f"Node {self.node_id}: starting election for term {term}")

        live_candidates = [self.node_id]
        election_message = {
            "cmd": "ELECTION",
            "term": term,
            "node_id": self.node_id,
            "candidate_id": self.node_id,
            "candidate_host": self.host,
            "candidate_client_port": self.client_port,
            "candidate_replication_port": self.replication_port,
        }
        for peer in self.peers:
            try:
                response = self._send_control_message(peer, election_message)
                self._observe_higher_term(response)
                if response.get("status") == "ACK":
                    live_candidates.append(int(response["node_id"]))
            except OSError as exc:
                print(f"Node {self.node_id}: election contact to {peer.node_id} failed: {exc}")

        winner_id = select_election_winner(live_candidates)
        if winner_id == self.node_id:
            self._become_leader(term)
        else:
            winner = self._find_peer(winner_id)
            with self._state_lock:
                self._role = "follower"
                self._leader = winner
                self._last_heartbeat = time.time()
                self._election_in_progress = False
            print(f"Node {self.node_id}: election term {term} won by node {winner_id}")

    def _become_leader(self, term: int) -> None:
        with self._state_lock:
            self._role = "leader"
            self._current_term = max(self._current_term, term)
            self._leader = self.self_peer()
            self._last_heartbeat = time.time()
            self._election_in_progress = False
            self._prepare_leader_connections()

        print(f"Node {self.node_id}: became leader for term {term}")
        coordinator = {
            "cmd": "COORDINATOR",
            "term": term,
            "leader_id": self.node_id,
            "leader_host": self.host,
            "leader_client_port": self.client_port,
            "leader_replication_port": self.replication_port,
        }
        for peer in self.peers:
            try:
                response = self._send_control_message(peer, coordinator)
                self._observe_higher_term(response)
            except OSError as exc:
                print(f"Node {self.node_id}: coordinator notice to {peer.node_id} failed: {exc}")

    def _send_control_message(self, peer: Peer, request: Dict[str, Any]) -> Dict[str, Any]:
        with socket.create_connection((peer.host, peer.replication_port), timeout=self.replication_timeout) as sock:
            sock.settimeout(self.replication_timeout)
            write_json_line(sock, request)
            return read_json_line(sock)

    def _observe_higher_term(self, response: Dict[str, Any]) -> None:
        response_term = response.get("term")
        if response_term is None:
            return
        response_term = int(response_term)
        with self._state_lock:
            if response_term > self._current_term:
                self._current_term = response_term
                self._role = "follower"
                self._leader = None
                self._last_heartbeat = time.time()
                self._election_in_progress = False

    def _find_peer(self, node_id: int) -> Optional[Peer]:
        if node_id == self.node_id:
            return self.self_peer()
        for peer in self.peers:
            if peer.node_id == node_id:
                return peer
        return None

    def _leader_hint(self) -> Dict[str, Any]:
        with self._state_lock:
            leader = self._leader
            role = self._role
            term = self._current_term
        payload: Dict[str, Any] = {"role": role, "term": term, "node_id": self.node_id}
        if leader is not None:
            payload.update(
                {
                    "leader_id": leader.node_id,
                    "leader_host": leader.host,
                    "leader_port": leader.client_port,
                }
            )
        return payload

    def _status_response(self) -> Dict[str, Any]:
        return {"status": "OK", **self._leader_hint()}

    def _prepare_leader_connections(self) -> None:
        for peer in self.peers:
            if peer.node_id not in self._replication_connections:
                self._replication_connections[peer.node_id] = ReplicationConnection(peer, self.replication_timeout)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Threaded Python KV store with WAL, replication, and election")
    parser.add_argument("--role", choices=["leader", "follower"], required=True)
    parser.add_argument("--node-id", type=int, default=None)
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--replication-port", type=int, default=DEFAULT_REPLICATION_PORT)
    parser.add_argument("--wal-path", default=None)
    parser.add_argument("--peers", default="", help="comma-separated id:host:client_port:replication_port entries")
    parser.add_argument("--followers", default="", help="legacy alias for --peers")
    parser.add_argument("--heartbeat-interval", type=float, default=0.5)
    parser.add_argument("--election-timeout", type=float, default=1.5)
    parser.add_argument("--replication-timeout", type=float, default=0.5)
    parser.add_argument("--strong-acks", choices=["all", "majority"], default="majority")
=======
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
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9
    return parser.parse_args()


def main() -> None:
    args = parse_args()
<<<<<<< HEAD
    node_id = args.node_id if args.node_id is not None else args.port
    peer_config = args.peers or args.followers
    peers = [parse_peer(item.strip()) for item in peer_config.split(",") if item.strip()]
    wal_path = args.wal_path or f"node_{node_id}.wal"

    node = KVNode(
        node_id=node_id,
        role=args.role,
        host=args.host,
        client_port=args.port,
        replication_port=args.replication_port,
        peers=peers,
        wal_path=wal_path,
        heartbeat_interval=args.heartbeat_interval,
        election_timeout=args.election_timeout,
        replication_timeout=args.replication_timeout,
        strong_acks=args.strong_acks,
    )
    node.start()
=======
    wal_path = f"{args.role}_{args.port}.wal"

    if args.role == "leader":
        followers = [item.strip() for item in args.followers.split(",") if item.strip()]
        start_leader(args.host, args.port, followers, wal_path)
    else:
        start_follower(args.host, args.port, args.leader_host, args.leader_port, args.replication_port, wal_path)
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9


if __name__ == "__main__":
    main()
