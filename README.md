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

## Resume Summary

Built a Python-based distributed key-value store using TCP sockets with leader-follower replication, write-ahead logging for persistence, and multithreaded request handling for concurrent clients.

## Current Scope

This is an educational backend systems project. It does not yet implement consensus, automatic failover, leader election, snapshotting, or WAL compaction.
