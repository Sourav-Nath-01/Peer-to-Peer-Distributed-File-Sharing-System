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
├── data/                    # runtime only, gitignored: per-tracker WAL + snapshot
│   └── tracker<N>/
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
    │   ├── tracker.h         # Tracker/User/Group/FileInfo state (Lamport-versioned)
    │   └── tracker.cpp       # control-plane server, WAL/snapshot persistence, inter-tracker sync
    └── client/
        └── client.cpp        # REPL, tracker control connection, background downloads, piece listener/fetcher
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
(parallel multi-seeder download that runs in the background and
auto-registers as seeder on completion — re-running the same command
against the same `dest_path` resumes an interrupted download instead of
starting over) · `show_downloads` (real in-progress state, not just a
before/after snapshot) · `stop_share <group_id> <filename>`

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

**Metadata organization.** `unordered_map`s for users and groups; group
membership, join requests, and file seeders are each an
`unordered_map<user, VersionedPresence>` (see Tracker synchronization
below) rather than a plain set, all behind a single mutex.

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
   `REQUEST`, `FILE`, `SEEDER`) that the full-state snapshot uses, so one
   parser (`apply_serialized_state`) handles both paths.
2. **Periodic full sync** — every 5s, each tracker pulls its peer's
   entire state over a fresh connection and merges it in, to reconcile
   anything a dropped real-time push missed (e.g. the peer was down at
   the moment of the event).

   Every mutable fact — is this user logged in, is this group deleted, is
   this user a member/requester/seeder — carries a Lamport clock version
   and the id of the tracker replica that wrote it (see
   `VersionedPresence` in `tracker.h`). A merge always keeps the
   higher-versioned record, ties broken by replica id, and a *deletion is
   a record too* (`present=0`/`deleted=1`) rather than an erase — so it
   propagates and survives a full-state pull instead of just vanishing
   locally. This is deliberately **not** full vector clocks (it can't
   distinguish concurrent writes from causally-ordered ones), but it is
   enough to make merges deterministic and to stop a stale replica from
   resurrecting something the other replica deleted — see Verified
   behavior. A tombstoned record is kept forever rather than garbage
   collected once both replicas are known to have converged; at this
   project's scale that's an accepted simplification, not an oversight.

**Persistence.** Every record a tracker applies — its own commands and
records synced in from its peer alike — is appended to a per-replica
write-ahead log (`data/tracker<N>/state.wal`) before that connection's
handler returns, using the exact same record format used everywhere
else. A background thread rotates the WAL into a fresh
`state.snapshot` (one `serialize_state()` dump) every 20s, so the log
never grows unbounded and a restart replays quickly. On startup, a
tracker loads its snapshot then replays whatever WAL has accumulated
since — through the same version-guarded merge used for peer sync, so
replay is naturally idempotent even if it overlaps the snapshot.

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

**Background downloads and resume.** The actual transfer runs on a
detached thread (see `run_download_worker` in `client.cpp`), so
`download_file` returns the prompt immediately and `show_downloads`
reports real in-progress piece counts rather than only ever showing a
finished transfer. That thread opens its *own* tracker connection
(logging itself back in) for the final auto-upload registration call —
never the interactive REPL's shared socket, since two threads
writing/reading one connection unsynchronized would corrupt the
protocol. Progress is tracked in a `.piecemap` sidecar next to the
destination file (one byte per piece, written the moment that piece is
hash-verified and durably `pwrite`n); re-running the same
`download_file` command against the same destination re-verifies
whatever the sidecar claims to have (a hard kill mid-write can't make a
corrupt piece look done) and fetches only what's still missing.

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
- **Crash recovery**: create state, `kill -9` the tracker mid-session,
  restart it, and confirm the WAL replay alone reconstructs it.
- **Snapshot rotation**: after the 20s snapshot interval, the WAL is
  confirmed truncated to empty and the snapshot alone (WAL deliberately
  blanked first) is enough to recover full state on restart.
- **No resurrection**: create a group, partition tracker 2 away (killed),
  delete the group on tracker 1, then bring tracker 2 back — tracker 2
  recovers its own *stale* pre-partition copy of the group from its own
  WAL first, and only after the periodic full sync from tracker 1
  converges does it correctly show the group gone. This is the exact
  failure mode called out as a known limitation before Phase 1 (a delete
  racing an insert/stale-add), now closed.
- **Background downloads are actually concurrent with the REPL**:
  `download_file` returns immediately and a `show_downloads` issued while
  a transfer is still running reports real partial piece counts, not just
  a finished/not-finished snapshot.
- **Resume from a genuine mid-transfer kill**: a download is `kill -9`'d
  partway through, the client is restarted, and re-issuing the identical
  `download_file` command reports `Resuming: N/M pieces already verified`
  for the exact count that had landed before the kill, fetches only the
  remainder, and finishes with a correct SHA1.
- **Malformed/hostile input does not crash the tracker**: garbage ports
  on `login`, non-numeric sizes on `upload_file`, and an unauthenticated
  `quit` over a raw socket all get rejected with an error reply instead
  of taking the process down.
- **A `download_file` error reply no longer hangs the client forever**:
  found during Phase 1 testing — the reply-reader only knew how to
  recognize a *successful* two-line reply, so any single-line error
  (e.g. downloading a file before its upload has finished) had no
  terminator it could detect and blocked on `recv()` indefinitely. Fixed
  with a short idle-timeout fallback once no more bytes arrive.

## Roadmap

The full phase-by-phase implementation plan (technical detail, file-level
notes, what each phase deletes/replaces) lives in [`ROADMAP.md`](ROADMAP.md).
This section is the short version.

Phase 0 was repo hygiene plus closing the gap between what tracker sync
claimed to do and what it actually did. Phase 1 (this state) made those
claims durable: a write-ahead log + periodic snapshot survive a hard
kill, Lamport-clock-tagged tombstones stop deletes from resurrecting,
downloads run in the background with real progress, and an interrupted
download resumes instead of restarting. Later phases replace the
hand-rolled tracker replication with a from-scratch Raft implementation,
add rarest-first piece scheduling and choking, move to BLAKE3 + content
addressing, and eventually go trackerless with a Kademlia DHT and NAT
traversal. Current known limitations, carried forward as future work
rather than silently glossed over:

- Replication is Lamport-clock LWW per fact, not full vector clocks or a
  real consensus protocol — it can't distinguish concurrent writes from
  causally-ordered ones, and there is no leader/quorum guarantee. Raft
  (Phase 3) is the intended replacement.
- Tombstones are retained forever rather than garbage-collected once
  both replicas are known to have converged.
- Piece scheduling is round-robin, not rarest-first, and there is no
  choking/tit-for-tat.
- Thread-per-client tracker I/O won't scale past a few thousand
  concurrent connections.
- The interactive REPL's own output isn't synchronized against a
  background download thread's progress lines — output can interleave
  cosmetically (not a correctness issue, just untidy in a busy terminal).
