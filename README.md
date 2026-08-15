<<<<<<< HEAD
# Distributed KV Store

A small Python key-value store that demonstrates WAL persistence, leader/follower replication, leader failure detection, election, and strong/eventual consistency knobs.

## Architecture

```text
                  client.py
                     |
              client TCP port
                     |
                 Leader
          local dict + WAL file
          /                  \
 replication TCP        replication TCP
        /                      \
  Follower 1                Follower 2
 local dict + WAL          local dict + WAL
```

Each node has two TCP listeners:

- client port: accepts `PUT`, `GET`, `DEL`, and `ROLE`
- replication port: accepts replicated writes, `PING`, `ELECTION`, and `COORDINATOR`

## Stage Status

| Stage | Implemented |
|---|---|
| Stage 1: single-node KV store, WAL, recovery, threaded TCP server | Yes |
| Stage 2: leader/follower synchronous replication | Yes |
| Stage 3: heartbeats, timeout detection, simple election, term fencing | Yes |
| Stage 4: strong/eventual consistency option | Yes |
| Polish: tests, README, demo commands | Yes |

## Protocol

Client requests are JSON objects, one per line:

```json
{"cmd":"PUT","key":"x","value":"1","consistency":"strong"}
{"cmd":"GET","key":"x"}
{"cmd":"DEL","key":"x","consistency":"eventual"}
{"cmd":"ROLE"}
```

Responses are also JSON lines:

```json
{"status":"OK","consistency":"strong","acks":2,"required_acks":1,"term":1}
{"status":"OK","value":"1","role":"follower","leader_id":1}
{"status":"ERR","msg":"not leader","leader_host":"127.0.0.1","leader_port":9002}
```

## Single Node

```bash
python server.py --role leader --node-id 1 --port 9000 --replication-port 9100
```

In another terminal:

```bash
python client.py PUT x one
python client.py GET x
python client.py DEL x
python client.py GET x
```

Restart the server and `GET` keys that were not deleted. The node rebuilds its in-memory dictionary by replaying its WAL.

## Three Nodes

Start each command in a separate terminal.

Node 1 starts as leader:

```bash
python server.py --role leader --node-id 1 --port 9000 --replication-port 9100 --peers 2:127.0.0.1:9001:9101,3:127.0.0.1:9002:9102
```

Node 2:

```bash
python server.py --role follower --node-id 2 --port 9001 --replication-port 9101 --peers 1:127.0.0.1:9000:9100,3:127.0.0.1:9002:9102
```

Node 3:

```bash
python server.py --role follower --node-id 3 --port 9002 --replication-port 9102 --peers 1:127.0.0.1:9000:9100,2:127.0.0.1:9001:9101
```

Write to the leader and read from a follower:

```bash
python client.py PUT name amit --host 127.0.0.1 --port 9000 --consistency strong
python client.py GET name --host 127.0.0.1 --port 9001
```

## Leader Failure Demo

Kill node 1. Followers stop receiving heartbeats. After the election timeout, the highest live node ID wins, so node 3 becomes leader.

Check roles:

```bash
python client.py ROLE --host 127.0.0.1 --port 9001
python client.py ROLE --host 127.0.0.1 --port 9002
```

Send a write using client-side failover:

```bash
python client.py PUT after_failover works --nodes 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 --consistency strong
```

The client first tries node 1, then other nodes. If it reaches a follower that knows the current leader, it follows the returned leader hint.

## Consistency Knobs

Strong write:

```bash
python client.py PUT x strong_value --nodes 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 --consistency strong
```

The leader writes locally, replicates to followers, waits for the configured ACK policy, and then responds. The default ACK policy is majority. Use `--strong-acks all` on the server if you want every follower to ACK.

Eventual write:

```bash
python client.py PUT x eventual_value --nodes 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 --consistency eventual
```

The leader writes locally and responds immediately, then replicates to followers in the background. This is faster but follower reads may briefly be stale.

## Design Decisions

- WAL is append-only JSON lines. Each `PUT` or `DEL` is flushed and `fsync`ed before the operation returns from the local store.
- Replication uses TCP JSON lines so the wire protocol is easy to inspect with a simple client.
- Heartbeats use `PING` messages from leader to followers.
- Election is a simplified bully-style rule: among live nodes, the highest node ID wins.
- Terms fence stale leaders. A node rejects replication messages with a term lower than the term it has already observed.
- Strong consistency defaults to majority ACKs so the cluster can keep writing after one node fails.

## Limitations

This is an educational implementation, not production Raft:

- no log index/commit index
- no catch-up replay for a follower that was offline during writes
- no snapshots or WAL compaction
- no automatic client service discovery beyond the simple `--nodes` retry list
- follower reads can be stale, especially after eventual writes

## Tests

```bash
python -m unittest
```

## Automated Demo

```bash
python demo.py
```

The script starts three local nodes, performs a strong write, reads from a follower, kills the original leader, waits for election, and writes again through the failover-aware client.
=======
# Distributed Key-Value Store

A lightweight Python distributed key-value store that demonstrates leader-follower replication, write-ahead logging, and concurrent TCP client handling.

## Features

- Supports `PUT`, `GET`, and `DEL` operations over a JSON-over-TCP protocol.
- Uses a leader-follower model where write requests are accepted by the leader and replicated to followers.
- Persists mutations through a write-ahead log so state can be recovered after restart.
- Handles multiple client connections using Python threads.
- Uses locks to protect shared in-memory state during concurrent access.

## Project Structure

```text
server.py   # KV store server, leader/follower modes, WAL, replication
client.py   # Small TCP client for sending sample requests
```

## Run Locally

Start a follower:

```bash
python server.py --role follower --port 9001 --replication-port 9101
```

Start the leader and connect it to the follower:

```bash
python server.py --role leader --port 9000 --followers 127.0.0.1:9101
```

Run the client:

```bash
python client.py
```

## Current Scope

This is an educational backend systems project. It does not yet implement consensus, automatic failover, leader election, snapshotting, or WAL compaction.
>>>>>>> 04927da66f559552c721d022d69a4d5bcbc73ab9
