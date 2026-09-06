# Technical Report
## Peer-to-Peer Distributed File Sharing System

AOS Assignment 3 — Monsoon 2025

---

## 1. Implementation Approach

### 1.1 Guiding principle: separate the control plane from the data plane

The system is built around one decision: **the tracker never touches file
data.** It stores only metadata — who exists, which groups they belong to,
what files a group has, the SHA1 hashes of those files, and who is currently
seeding them. Every byte of file content moves directly between clients.

This keeps the tracker small and cheap (its state is a few maps), and means
adding seeders adds bandwidth to the system rather than load to the tracker.

### 1.2 Every client is both halves of the system

A client is simultaneously:

- a **seeder** — a small server thread answering piece requests for files it
  holds, and
- a **leecher** — one or more background downloads, each pulling pieces from
  several peers at once.

Because a completed download registers itself as a new seeder, a file becomes
more available the more it is downloaded.

### 1.3 Module structure

The code was deliberately split so each file has a single responsibility,
rather than two large `.cpp` files:

| File | Responsibility |
|---|---|
| `common/protocol.{h,cpp}` | Message framing, reliable send/receive, shared constants |
| `common/sha1.{h,cpp}` | SHA1, including an incremental interface for streaming |
| `tracker/tracker.h` | Tracker data structures |
| `tracker/state.cpp` | Record serialization and merge rules |
| `tracker/sync.cpp` | Tracker-to-tracker synchronization |
| `tracker/main.cpp` | Server socket, command handlers, console |
| `client/client.h` | Client data structures |
| `client/tracker_conn.cpp` | Tracker connection with failover |
| `client/peer.cpp` | Piece server (seeding) and piece fetching |
| `client/download.cpp` | Download manager, scheduling, verification |
| `client/main.cpp` | Command loop |

### 1.4 Threading model

| Thread | Purpose |
|---|---|
| Tracker: main | Accepts connections |
| Tracker: one per connection | Handles that client until it disconnects |
| Tracker: sync | Pulls the peer's full state every 5 s |
| Tracker: console | Reads `quit` from the local terminal |
| Client: main | Command loop — never blocks on a transfer |
| Client: piece server | One short-lived thread per incoming piece request |
| Client: one per download | Owns a download, manages its workers |
| Client: ≤ 8 workers per download | Fetch, verify, write pieces |

Thread-per-connection was chosen over an event loop because the client count
is small (the spec tests with 3) and it lets every handler be a
straightforward blocking read. Correctness was valued over the scalability an
`epoll` design would add but that this workload never needs.

**Concurrency control.** All tracker state sits behind a single mutex. The
critical sections are short map operations, and one lock removes any
possibility of lock-ordering deadlocks — the classic failure mode when a
`users` lock and a `groups` lock are taken in different orders by different
handlers. On the client, `SharedFiles` has its own mutex, download progress
counters are `std::atomic`, and the tracker connection serializes each
request/response pair so two threads cannot interleave on one socket.

---

## 2. Synchronization Algorithm Design

This is the part of the system with the most subtlety, because two trackers
accept changes independently and must still agree.

### 2.1 Two mechanisms, different jobs

**Immediate push (the fast path).** Every state change is sent to the other
tracker as a single record the moment it happens. In normal operation the
two trackers agree within milliseconds. If the peer is unreachable the push
is simply dropped — there is no retry queue and nothing blocks, so a dead
tracker never slows down the live one.

**Periodic full exchange (the recovery path).** Every 5 seconds each tracker
asks the other for its complete state and merges it. This covers everything
the fast path can miss: pushes dropped while the peer was down, and a tracker
that restarts with empty state and needs to rebuild.

Neither mechanism alone is sufficient. Push alone loses updates during an
outage; polling alone would make normal operation laggy. Together they give
fast convergence plus guaranteed eventual recovery.

### 2.2 Conflict resolution: Lamport clock with last-writer-wins

When two trackers merge state, something must decide which copy wins.

Each tracker keeps a **logical clock** — a counter. A locally originated
change stamps the record with the next clock value and the tracker's own id.
When merging, the record with the higher `(version, tracker_id)` wins;
`tracker_id` only breaks ties between changes made at the same clock value.

The essential rule: **on receiving any record, a tracker advances its clock
past the value it just saw.** This guarantees that a change made later is
numbered higher than anything the tracker has already observed, from either
source. This is a Lamport clock, and it makes merging deterministic — both
trackers reach the same answer regardless of the order records arrive in.

```
is_newer(new_ver, new_tid, old_ver, old_tid):
    if new_ver != old_ver: return new_ver > old_ver
    return new_tid > old_tid
```

### 2.3 Tombstones: why deletions are stored, not erased

This was the single most important correctness insight in the project.

If "user left group" were implemented by erasing the map entry, the deletion
would be **invisible** to the other tracker. A full state exchange only lists
what currently exists, so the peer — which still remembers the membership —
would helpfully send it back, and the user would silently reappear in the
group. The deletion would undo itself.

The fix is to make removal a *fact* rather than an absence: a removal sets
`present = false` and keeps the record. The deletion then carries a version,
propagates like any other record, and correctly beats the older "is a member"
record on the peer.

```cpp
struct Presence {
    bool present;       // false = tombstone (removed)
    uint64_t version;   // logical clock value of the change
    int tracker_id;     // which tracker made it (tie-break)
};
```

The same pattern covers group deletion (`GROUP ... deleted=1`) and
`stop_share` (`SEEDER ... present=0`).

**Trade-off:** tombstones are never garbage collected, so state grows
monotonically with deletions. For an assignment-scale system that is
irrelevant; a production design would add a collection horizon once both
replicas are known to have converged past a version.

### 2.4 Client-side failover

Synchronization is only useful if clients can actually use the second
tracker. When a request fails, the client transparently reconnects to the
other tracker, **replays its login** (sessions are per connection, so the new
tracker has never seen this client), and retries the request once. A tracker
crash costs the user one extra round trip and nothing else.

### 2.5 Verified behaviour

- Kill tracker 1 mid-session → client reconnects to tracker 2 and still sees
  every group and file.
- Restart tracker 1 with empty state → it rebuilds from tracker 2 within one
  sync interval.
- Kill tracker 2, make a change on tracker 1 while it is down, restart
  tracker 2 → it converges on its own.

---

## 3. Piece Selection Strategy

### 3.1 The algorithm

Pieces are handed out by a **single shared atomic counter**:

```cpp
int piece_index = next_piece.fetch_add(1);
if (piece_index >= total_pieces) break;
```

This gives three properties for almost no code:

1. **No duplicate work** — each index is handed out exactly once, so no two
   workers ever fetch the same piece.
2. **Automatic load balancing** — a worker that finishes early immediately
   takes the next piece. Fast workers naturally do more, and no worker sits
   idle while another has a queue. This is work-stealing without a work queue.
3. **Lock-free** — a single atomic increment, no mutex on the hot path.

Peer choice is derived from the piece index:

```cpp
peer = peers[(piece_index + attempt) % peers.size()];
```

Consecutive pieces map to consecutive peers, so load spreads evenly across
every seeder with **no coordination between workers at all** — each worker
computes its target independently.

### 3.2 Retry goes to a different peer

The `+ attempt` term is deliberate. When a piece fails — peer unreachable, or
the SHA1 does not match — the retry lands on the *next* peer, not the one
that just failed. This is what the specification means by re-requesting a
corrupted piece from a different peer. A piece is retried up to 4 times
before the download reports failure.

### 3.3 Why not rarest-first

BitTorrent uses rarest-first because in a real swarm peers hold different
subsets of a file, and the rarest piece is the one most at risk of
disappearing. **That condition does not hold here:** in this system every
seeder registered with the tracker holds the *complete* file. No piece is
rarer than another, so rarest-first would compute a priority order in which
every piece has identical priority — pure overhead for zero benefit.

Given that, the only thing worth optimising is spreading load across peers,
which the modulo assignment does directly. Choosing the simpler algorithm
here is a consequence of the system's properties, not a shortcut.

### 3.4 Memory behaviour

Only one 512 KB piece is in memory per worker, and each verified piece is
written straight to its final offset with `pwrite`, which also means workers
never contend over a shared file position. Hashing streams the file one
piece at a time rather than loading it.

Result: a **1 GB transfer used 8.9 MB of resident memory** — roughly one
piece per worker plus overhead, independent of file size.

---

## 4. Protocol Design Rationale

### 4.1 The core problem: TCP has no message boundaries

TCP is a byte stream. A `send()` of 100 bytes may arrive as one read of 100,
two reads of 50, or be glued onto the next message. Any protocol that ignores
this works in testing on localhost and fails under load or on a real network.

### 4.2 The solution: count-prefixed responses

```
Request:   <command> <arg1> <arg2> ...\n
Response:  <STATUS> <line_count>\n
           <body line 1>\n
           ... exactly line_count lines ...
```

`STATUS` is `OK` or `ERR`, satisfying the requirement for status indicators
and error codes; the body of an `ERR` reply is a human-readable reason.

**Putting the line count in the header is the key decision.** The reader is
told up front exactly how many lines follow, so it keeps reading until it has
them all. There is no guessing where a message ends and no sentinel to
collide with real data. Partial transmission stops being a special case —
handling it *is* the normal code path.

The alternative considered was a binary length prefix. It was rejected
because a text protocol can be read and debugged directly with `nc` or
`/dev/tcp`, which proved valuable during testing, and because it avoids
byte-order concerns for zero real cost at this scale.

### 4.3 Binary bodies

Piece transfer needs raw bytes, not text, so it uses the same idea with a
byte count:

```
Request:   GET_PIECE <group_id> <file_name> <piece_index>\n
Success:   OK <byte_count>\n  followed by exactly byte_count raw bytes
Failure:   ERR 1\n<reason>\n
```

The group id is included so two groups can hold files with the same name
without colliding.

### 4.4 One record format for three jobs

The same one-line-per-fact format serves the full state exchange, incremental
updates, and applying either:

```
USER    <id> <password> <logged_in> <ip> <port> <version> <tracker>
GROUP   <id> <owner> <deleted> <version> <tracker>
MEMBER  <group> <user> <present> <version> <tracker>
REQUEST <group> <user> <present> <version> <tracker>
FILE    <group> <name> <size> <file_hash> <piece_hash>...
SEEDER  <group> <name> <user> <present> <version> <tracker>
```

One format means **one parser to get right**. An incremental update is
literally one line out of what a full exchange would have sent, so the two
paths cannot drift apart — a class of bug that is otherwise very easy to
introduce and very hard to notice.

### 4.5 Reliable I/O everywhere

Every write goes through `send_all()`, which loops until the whole buffer is
sent. Every fixed-size read goes through `recv_exact()`. This is not
theoretical: a 512 KB piece **never** fits in one TCP segment, and a 1 GB
file's `upload_file` command carries 2048 piece hashes in a single ~84 KB
line. Both are routinely short-written by the kernel.

---

## 5. Challenges Encountered and Solutions

### 5.1 The buffered reader silently eating binary data

**The bug.** Downloads worked for one client and failed for another, with no
pattern. The cause: `LineReader` reads up to 4096 bytes at a time to find a
newline. When reading the `OK <n>` header of a piece reply, one `recv()`
frequently returned the header **and the first few kilobytes of the piece**.
Those extra bytes sat in the reader's buffer. The body read then went
straight to the socket, skipping them — so the piece was short and
misaligned, and every retry failed the same way.

**Why it was intermittent.** If the header happened to arrive in its own TCP
segment, the buffer was empty and everything worked. Whether that happened
depended on timing — a genuine race.

**The fix.** `LineReader::read_body()`, which drains the reader's buffer
before touching the socket:

```cpp
size_t from_buffer = min(buffer_.size(), len);
copy buffered bytes into buf; erase them from buffer_
if (from_buffer < len) recv_exact(fd_, buf + from_buffer, len - from_buffer);
```

**Lesson.** Never mix a buffered reader with raw socket reads on the same
descriptor. Once a reader owns a socket, *all* reads must go through it.

### 5.2 A synchronization deadlock that stopped sync permanently

The original design had the requesting tracker read the peer's state until
the connection closed, while the peer kept the connection open for further
commands. Neither side ever moved. Synchronization appeared to work at
startup and then silently stopped forever — the worst kind of failure,
because nothing errors out.

The counted-response format fixed this by construction: the reader knows
exactly how many records to expect and stops there. This is the direct payoff
of the framing decision in section 4.2.

### 5.3 Deleted state resurrecting itself

Covered in section 2.3. The symptom was a user reappearing in a group after
leaving. The cause was that a full-state exchange can only describe what
exists, so absence was indistinguishable from "the peer hasn't heard yet."
Tombstones made the deletion an explicit, versioned fact.

### 5.4 A background thread using a connection it had not authenticated

When a download finishes it registers itself as a seeder. The natural
implementation — open a fresh tracker connection for that call — failed with
"not logged in", because login state is **per connection** and the new
connection had never authenticated.

Two options were considered: cache the credentials and re-login, or share the
existing authenticated connection. The second was chosen: the download thread
uses the shared `TrackerConn`, which serializes each request/response pair
with a mutex. This avoids duplicating session state, and the lock is held
only for one short round trip.

### 5.5 Untrusted input crashing the tracker

`std::stoi` throws on malformed input. An uncaught throw inside a connection
thread terminates the **entire process** — so a single malformed message from
any client could take down the tracker for everyone.

All network input is now parsed through `parse_int` / `parse_size` /
`parse_address`, which return `false` instead of throwing. Verified by
sending garbage addresses, non-numeric sizes and unknown commands over a raw
socket: each is rejected with an `ERR` reply and the tracker keeps serving.

### 5.6 Path traversal in the piece server

An early version resolved a piece request by treating the requested filename
as a path when it was not otherwise known, which would let any peer request
`../../etc/passwd`. The piece server now serves **only** paths it registered
itself in `SharedFiles`; an unknown name is refused outright.

---

## 6. Testing Summary

| Area | Result |
|---|---|
| Functional suite (2 trackers, 3 clients, 23 checks) | 23/23 pass |
| File types: text, executable, gzip, binary blob | all SHA1-identical after transfer |
| 1 GiB file (2048 pieces) | upload+hash 24 s; download 28 s (~36 MB/s); SHA1 verified |
| Peak client memory during 1 GB transfer | 8.9 MB |
| 200 MB file | verified; 8.7 MB RSS |
| Concurrent downloads | two 150 MB files observed simultaneously at 164/287 and 161/287 pieces, both verified |
| Seeder killed mid-session | remaining seeder serves the file, download completes |
| Tracker killed mid-session | client fails over, all state intact |
| Tracker restarted empty | rebuilds from peer within one sync interval |
| Malformed / hostile input | rejected with `ERR`, no crash |
| ASan + UBSan + LeakSanitizer | clean — no leaks, no memory errors, no UB |
| Compiler warnings (`-Wall -Wextra`) | zero |

Detailed procedures are in `README.md` §10.

---

## 7. References

- **RFC 3174** — *US Secure Hash Algorithm 1 (SHA1)*. Used for the padding
  and block-processing rules of the SHA1 implementation.
- **Bram Cohen, "Incentives Build Robustness in BitTorrent" (2003)** —
  background on piece-based transfer and rarest-first, which informed the
  decision in §3.3 *not* to use rarest-first here.
- **Leslie Lamport, "Time, Clocks, and the Ordering of Events in a
  Distributed System", CACM 21(7), 1978** — the logical clock scheme used for
  conflict resolution in §2.2.
- **W. Richard Stevens, *UNIX Network Programming, Vol. 1*** — partial
  read/write semantics on stream sockets, which motivated `send_all` and
  `recv_exact`.
- **Linux man pages** — `send(2)`, `recv(2)`, `pread(2)`/`pwrite(2)`,
  `socket(7)`, `tcp(7)`.
- **cppreference.com** — `std::atomic`, `std::mutex`, `std::thread` semantics.

No external libraries, torrent implementations, or code from other
submissions were used. The SHA1 implementation, all networking, and all
synchronization logic are original to this project.
