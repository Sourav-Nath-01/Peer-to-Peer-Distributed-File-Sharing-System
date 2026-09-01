# Peer-to-Peer Distributed File Sharing System

A BitTorrent-style peer-to-peer file sharing system in C++17, with a
synchronized dual-tracker control plane. Clients create/join groups,
upload files (registering metadata with the tracker), download files in
parallel chunks from multiple peers, and automatically become seeders
after a successful download.

## Project layout

```
.
├── CMakeLists.txt          # single build: builds both binaries into build/bin/
├── config/
│   └── tracker_info.txt    # "<ip> <port>" per line, one per tracker replica
├── docs/
│   └── performance-analysis-report.pdf
├── scripts/
│   ├── build.sh             # cmake configure + build
│   ├── run_tracker.sh <1|2> # start tracker replica 1 or 2
│   └── run_client.sh <ip:port>
└── src/
    ├── common/
    │   ├── protocol.h       # shared wire constants (piece size, timeouts, verbs)
    │   ├── sha1.{h,cpp}      # SHA1 (piece/file integrity + PBKDF2 primitive)
    │   └── crypto.{h,cpp}    # PBKDF2-HMAC-SHA1 password hashing
    ├── tracker/
    │   ├── tracker.h         # Tracker/User/Group/FileInfo state
    │   └── tracker.cpp       # control-plane server + inter-tracker sync
    └── client/
        └── client.cpp        # REPL, tracker control connection, piece listener/fetcher
```

## Build

Requires CMake ≥ 3.16 and a C++17 compiler.

```sh
./scripts/build.sh
# equivalent to:
#   cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
#   cmake --build build -j
```

Produces `build/bin/tracker` and `build/bin/client`.

## Run

Two tracker replicas, addresses read from `config/tracker_info.txt`:

```sh
# terminal 1
./scripts/run_tracker.sh 1

# terminal 2
./scripts/run_tracker.sh 2
```

A client, listening for peer piece requests on its own address and
connecting to whichever tracker in `config/tracker_info.txt` answers first:

```sh
./scripts/run_client.sh 127.0.0.1:6065
```

### Example session

```
> create_user user1 pass1
Tracker: User created successfully

> login user1 pass1
Tracker: Login successful

> create_group g1
Tracker: Group created successfully

> upload_file g1 sample_100MB.bin
Tracker: File uploaded successfully

> download_file g1 sample_100MB.bin ../downloads/out.bin
Downloading sample_100MB.bin (104857600 bytes) using 2 seeder(s)
Thread 0: Piece 1/200 OK
Thread 1: Piece 2/200 OK
...
Download complete, verified SHA1: 91c8af603e8cec6913e846bd82f43e78f002551f
Download complete. Registering as a new seeder...
Tracker confirmation: File uploaded successfully
```

## Supported commands

**User & group management** — `create_user <user_id> <password>` ·
`login <user_id> <password>` · `logout` · `create_group <group_id>` ·
`join_group <group_id>` · `leave_group <group_id>` · `list_groups` ·
`list_requests <group_id>` · `accept_request <group_id> <user_id>`

**File sharing** — `upload_file <group_id> <file_path>` (registers
metadata: size, full SHA1, per-piece SHA1s, with the tracker) ·
`list_files <group_id>` · `download_file <group_id> <filename> <dest_path>`
(parallel multi-seeder download, verified, auto-registers as seeder) ·
`show_downloads` · `stop_share <group_id> <filename>`

There is deliberately **no network `quit` command** — shutting a tracker
down is a local action typed into its own console, not something a remote,
unauthenticated peer can trigger.

## Implementation notes

**Connection handling.** The tracker is a thread-per-client server:
the main thread accepts and spawns a detached thread per control
connection, with `tracker.mtx` guarding the shared user/group/file state.
One slow or hostile client cannot block others' requests, though at very
high connection counts thread-per-client is the first thing that would
need to change (see Roadmap).

**Metadata organization.** In-memory `unordered_map`s for users and
groups, `unordered_set`s for members/requests/seeders, all behind a
single mutex.

**Password storage.** Passwords are never stored, synchronized, or
logged in plaintext — `create_user`/`login` hash with PBKDF2-HMAC-SHA1
(100k iterations, random salt per user; see `src/common/crypto.cpp`) and
only the encoded hash ever leaves that boundary. This is a self-contained
choice made to avoid pulling in a crypto library the build didn't already
depend on; Argon2id via libsodium would be the production-grade upgrade.

**Tracker synchronization.** Two mechanisms keep the replicas
consistent, and both are exercised in practice (see Verified behavior
below), not just described:
1. **Event-driven sync** — every state-changing command
   (`create_user`, `login`, `create_group`, `join_group`,
   `accept_request`, `leave_group`, `upload_file`, `stop_share`, ...)
   immediately pushes one `SYNC <record>` line to the peer tracker, using
   the same per-record token format (`USER`, `ADDR`, `GROUP`, `MEMBER`,
   `MEMBER_LEAVE`, `REQUEST`, `ACCEPT`, `FILE`, `SEEDER`, `STOP_SHARE`)
   that the full-state snapshot uses, so one parser (`apply_serialized_state`)
   handles both paths.
2. **Periodic full sync** — every 5s, each tracker pulls its peer's
   entire state over a fresh connection and merges it in, to reconcile
   anything a dropped real-time push missed (e.g. the peer was down at
   the moment of the event).

   *Known limitation:* the merge is a plain union with no version
   vectors or tombstones, so a delete that races an insert can still
   resurrect state. Real convergence is future work — see Roadmap.

**Parallel downloads.** Files are split into 512 KiB pieces
(`protocol::PIECE_SIZE`). A client spawns up to
`protocol::MAX_DOWNLOAD_THREADS` (16) workers, sized from seeder count
and hardware concurrency, each fetching different pieces from possibly
different seeders and writing at a computed `pwrite` offset — no
inter-thread contention on the output file.

**Integrity.** Every piece is SHA1-verified against the tracker's
piece-hash list as it arrives (bad pieces are retried against another
seeder), and the whole file is SHA1-verified again before it's accepted
and the client registers itself as a new seeder.

**Piece server.** A peer only ever serves a path it registered itself
(via its own `upload_file` or a download it completed) — there is no
fallback to an attacker-supplied path, so a `REQUEST_PIECE` for a
filename the peer doesn't recognize is rejected rather than opened from
disk directly.

## Verified behavior

The claims above aren't just descriptions — they were exercised
end-to-end against the built binaries:

- **Upload → parallel multi-threaded download → SHA1 match**, across a
  real dual-tracker setup.
- **Mid-session tracker failover**: kill the tracker a client is
  connected to, and a query against the surviving replica returns the
  *same* file metadata (size, full hash, seeders) — because it was kept
  in sync in real time, not just partially replicated.
- **Periodic full sync in isolation**: create state on tracker 1 while
  tracker 2 is not running (so the real-time push has nowhere to go),
  then start tracker 2 — it picks up that state on its own via the
  periodic pull, with no client ever having talked to it directly.
- **Malformed/hostile input does not crash the tracker**: garbage ports
  on `login`, non-numeric sizes on `upload_file`, and an unauthenticated
  `quit` over a raw socket all get rejected with an error reply instead
  of taking the process down.

## Roadmap

This is Phase 0 of a larger plan (repo hygiene + closing the gap
between what the tracker sync claimed to do and what it actually did).
Later phases replace the hand-rolled tracker replication with a
from-scratch Raft implementation, add rarest-first piece scheduling and
choking, move to BLAKE3 + content addressing, and eventually go
trackerless with a Kademlia DHT and NAT traversal. Current known
limitations, carried forward as future work rather than silently
glossed over:

- Metadata is in-memory only — a tracker restart loses all state (no
  WAL/snapshot persistence yet).
- Tracker replication is last-writer-wins-by-union, not a version-vector
  merge — concurrent delete/insert races are not fully resolved.
- Piece scheduling is round-robin, not rarest-first.
- No resume support for an interrupted download.
- Thread-per-client tracker I/O won't scale past a few thousand
  concurrent connections.
