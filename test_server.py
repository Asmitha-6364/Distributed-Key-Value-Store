import tempfile
import unittest
from pathlib import Path

from server import KVNode, KVStore, Peer, select_election_winner


class KVStoreTests(unittest.TestCase):
    def test_recovers_latest_state_from_wal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal_path = str(Path(tmp) / "node.wal")

            store = KVStore(wal_path)
            store.apply_write("PUT", "x", "one")
            store.apply_write("PUT", "y", {"nested": True})
            store.apply_write("DEL", "x")
            store.close()

            recovered = KVStore(wal_path)
            self.assertIsNone(recovered.get("x"))
            self.assertEqual(recovered.get("y"), {"nested": True})
            recovered.close()


class ElectionTests(unittest.TestCase):
    def test_highest_node_id_wins_election(self) -> None:
        self.assertEqual(select_election_winner([1, 3, 2]), 3)

    def test_majority_ack_count_for_three_node_cluster(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            node = KVNode(
                node_id=1,
                role="leader",
                host="127.0.0.1",
                client_port=9000,
                replication_port=9100,
                peers=[
                    Peer(2, "127.0.0.1", 9001, 9101),
                    Peer(3, "127.0.0.1", 9002, 9102),
                ],
                wal_path=str(Path(tmp) / "node.wal"),
                heartbeat_interval=0.5,
                election_timeout=1.5,
                replication_timeout=0.1,
                strong_acks="majority",
            )
            self.assertEqual(node._required_follower_acks(), 1)
            node.store.close()

    def test_stale_term_replication_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            node = KVNode(
                node_id=2,
                role="follower",
                host="127.0.0.1",
                client_port=9001,
                replication_port=9101,
                peers=[],
                wal_path=str(Path(tmp) / "node.wal"),
                heartbeat_interval=0.5,
                election_timeout=1.5,
                replication_timeout=0.1,
                strong_acks="majority",
            )

            fresh_ping = {
                "cmd": "PING",
                "term": 5,
                "leader_id": 3,
                "leader_host": "127.0.0.1",
                "leader_client_port": 9002,
                "leader_replication_port": 9102,
            }
            self.assertEqual(node.handle_replication_request(fresh_ping)["status"], "ACK")

            stale_write = {
                "cmd": "PUT",
                "term": 4,
                "leader_id": 1,
                "leader_host": "127.0.0.1",
                "leader_client_port": 9000,
                "leader_replication_port": 9100,
                "key": "x",
                "value": "stale",
            }
            response = node.handle_replication_request(stale_write)
            self.assertEqual(response["status"], "ERR")
            self.assertEqual(response["message"], "stale term")
            self.assertIsNone(node.store.get("x"))
            node.store.close()


if __name__ == "__main__":
    unittest.main()
