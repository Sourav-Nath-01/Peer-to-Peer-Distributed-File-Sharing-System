# Peer-to-Peer Distributed File Sharing System

A BitTorrent-style file sharing system: users form groups, share files inside
them, and download those files in 512 KB pieces pulled from several peers at
once. Two tracker servers hold the metadata and keep each other in sync; the
file data itself never touches a tracker and moves directly between clients.

---

## 1. Compilation

Requires `g++` with C++17 support. No external libraries are used.

```sh
cd tracker && make      # builds ./tracker/tracker
cd ../client && make    # builds ./client/client
```

`make clean` in either directory removes the objects and the binary.

Both targets build with `-Wall -Wextra` and produce no warnings.

## 2. Running the system

`tracker_info.txt` holds one `<ip> <port>` per line, first line = tracker 1,
second line = tracker 2:

```
127.0.0.1 5000
127.0.0.1 5001
```

Start both trackers, each in its own terminal:

```sh
./tracker/tracker tracker/tracker_info.txt 1
./tracker/tracker tracker/tracker_info.txt 2
```

Typing `quit` in a tracker's own terminal shuts it down. There is no network
command that can shut a tracker down.

Start a client, giving the address **it** will listen on for piece requests:

```sh
./client/client 127.0.0.1:6001 client/tracker_info.txt
```

### Example session

```
> create_user alice secret
User created successfully
> login alice secret
Login successful
> create_group music
Group created successfully
> upload_file music song.mp3
Hashing song.mp3 ...
File uploaded successfully

# in another client
> create_user bob secret
> login bob secret
> join_group music
Join request sent

# back in alice's client
> list_requests music
bob
> accept_request music bob

# bob downloads
> download_file music song.mp3 ./song_copy.mp3
Downloading song.mp3 (5242880 bytes, 10 pieces) from 1 peer(s) in the background.
> show_downloads
[D] [music] song.mp3  (6/10 pieces)
> show_downloads
[C] [music] song.mp3
```

## 3. Commands

**Users and groups**

| Command | Description |
|---|---|
| `create_user <user_id> <password>` | Register a new account |
| `login <user_id> <password>` | Authenticate and start a session |
| `logout` | End the session and stop sharing all files |
| `create_group <group_id>` | Create a group (you become the owner) |
| `join_group <group_id>` | Request to join a group |
| `leave_group <group_id>` | Leave a group (owner leaving deletes it) |
| `list_groups` | List all groups |
| `list_requests <group_id>` | Show pending join requests (owner only) |
| `accept_request <group_id> <user_id>` | Accept a join request (owner only) |

**Files**

| Command | Description |
|---|---|
| `upload_file <group_id> <file_path>` | Share a file with a group |
| `list_files <group_id>` | List files available in a group |
| `download_file <group_id> <file_name> <dest_path>` | Download from the group's peers |
| `show_downloads` | Show download progress |
| `stop_share <group_id> <file_name>` | Stop sharing a file |

`help` prints this list; `exit` closes the client.

---

## 4. Architecture

```
       tracker 1  <--- synchronization --->  tracker 2
           ^                                     ^
           |         metadata only               |
           +------------------+------------------+
                              |
                    +---------+---------+
                    |                   |
                 client A ---------- client B
                        file pieces
                     (direct, no tracker)
```

A tracker stores **only metadata**: who exists, which groups they are in,
which files a group has, the SHA1 hashes of those files, and which users are
currently seeding them. Every byte of file content travels directly from one
client to another.

Every client is both a **seeder** and a **leecher**: it runs a small server
answering piece requests for files it holds, while separately downloading
files from other peers.

### Source layout

| File | Responsibility |
|---|---|
| `common/protocol.{h,cpp}` | Message framing, reliable send/receive, shared constants |
| `common/sha1.{h,cpp}` | SHA1, including an incremental interface for streaming |
| `tracker/tracker.h` | Tracker data structures |
| `tracker/state.cpp` | Record serialization and the merge rules |
| `tracker/sync.cpp` | Tracker-to-tracker synchronization |
| `tracker/main.cpp` | Server socket, command handlers, console |
| `client/client.h` | Client data structures |
| `client/tracker_conn.cpp` | Connection to the tracker, with failover |
| `client/peer.cpp` | Piece server (seeding) and piece fetching |
| `client/download.cpp` | Download manager, piece scheduling, verification |
| `client/main.cpp` | Command loop |

### Threading model

| Thread | Purpose |
|---|---|
| Tracker: main | Accepts connections |
| Tracker: one per connection | Handles that client's commands until it disconnects |
| Tracker: sync | Pulls the peer tracker's full state every 5s |
| Tracker: console | Reads `quit` from the local terminal |
| Client: main | Command loop (never blocks on a transfer) |
| Client: piece server | Accepts peer connections, one short-lived thread per request |
| Client: one per download | Owns a download and manages its workers |
| Client: up to 8 workers per download | Fetch, verify and write pieces |

Thread-per-connection is chosen because the number of clients is small and
it keeps every handler a straightforward blocking read, which is far easier
to reason about than an event loop.

---

## 5. Network protocol

All three conversations use the same line-based framing. One line is one
message, fields are space separated, and there are no length-prefixed
binary headers to byte-swap.

### Request / response

```
Request:   <command> <arg1> <arg2> ...\n
Response:  <STATUS> <line_count>\n
           <body line 1>\n
           ... exactly line_count lines ...
```

`STATUS` is `OK` or `ERR`. The body of an `ERR` reply is a human-readable
reason.

**Putting the line count in the header is the key design decision.** TCP is
a byte stream, so a reply can arrive split across several reads or glued to
the next one. Because the reader is told up front exactly how many lines
follow, it simply keeps reading until it has them all. There is no guessing
where a message ends, and a partial transmission is handled by definition.

Examples:

```
create_user alice pw        ->  OK 1
                                User created successfully

login bob wrongpw ...       ->  ERR 1
                                Incorrect password

list_groups                 ->  OK 2
                                music
                                photos

download_file music a.mp3   ->  OK 3
                                5242880 3f1a...c2       (size, whole-file SHA1)
                                127.0.0.1:6001 127.0.0.1:6002   (seeders)
                                a1b2... c3d4... ...     (per-piece SHA1s)
```

### Peer-to-peer piece transfer

```
Request:   GET_PIECE <group_id> <file_name> <piece_index>\n
Success:   OK <byte_count>\n  followed by exactly byte_count raw bytes
Failure:   ERR 1\n<reason>\n
```

The byte count makes the binary body safe to reassemble: a 512 KB piece
never arrives in one TCP segment, and the receiver keeps reading until it
has every byte. The group id is part of the request so two groups can hold
files with the same name without colliding.

### Tracker-to-tracker

```
SYNC <record>\n     apply one state record (no reply expected)
SYNC_ALL\n          ->  OK <n> followed by n records: the sender's whole state
```

### Record format

The same one-line-per-fact format serves three jobs: the full state
exchange, incremental updates, and applying either. One format means one
parser to get right.

```
USER    <id> <password> <logged_in> <ip> <port> <version> <tracker>
GROUP   <id> <owner> <deleted> <version> <tracker>
MEMBER  <group> <user> <present> <version> <tracker>
REQUEST <group> <user> <present> <version> <tracker>
FILE    <group> <name> <size> <file_hash> <piece_hash>...
SEEDER  <group> <name> <user> <present> <version> <tracker>
```

---

## 6. Key algorithms

### 6.1 Tracker synchronization

Two mechanisms work together:

1. **Immediate push.** Every state change is sent to the other tracker as a
   single record the moment it happens. During normal operation the two
   trackers agree within milliseconds. If the peer is unreachable the push is
   dropped — there is no retry queue and nothing blocks.

2. **Periodic full exchange.** Every 5 seconds each tracker asks the other
   for its complete state and merges it. This is the recovery path: anything
   missed while a tracker was down is picked up here, so a tracker that
   restarts rebuilds its state automatically from its peer.

**Conflict resolution — why records carry a version.** Both trackers accept
changes independently, so a merge needs a rule for which copy wins. Each
tracker keeps a logical clock (a counter). A local change stamps the record
with the next clock value and the tracker's own id; a merge keeps the record
with the higher `(version, tracker_id)`, where the id only breaks ties. On
receiving any record a tracker advances its clock past the value it just saw,
so a later local change always outranks anything already seen. This is a
**Lamport clock with last-writer-wins resolution**.

**Why deletions are stored rather than erased.** If "user left group" erased
the entry, the deletion would be invisible to the other tracker: a full state
exchange only lists what currently exists, so the peer would helpfully re-add
the member it still remembers, and the user would reappear in the group.
Instead a removal sets `present = false` and keeps the record (a
**tombstone**), making the deletion a versioned fact that propagates like any
other.

### 6.2 Piece selection

Pieces are handed out by a single shared atomic counter, so **each piece is
claimed by exactly one worker and never downloaded twice**. A worker takes
the next piece index, then requests it from peer number
`piece_index % peer_count`. Because consecutive pieces map to consecutive
peers, load spreads evenly across all available seeders with no coordination
between workers.

On failure (peer unreachable, or the SHA1 does not match) the retry adds one
to the peer index, so **every attempt asks a different peer** — which is what
the specification means by re-requesting a corrupted piece from another peer.
A piece is retried up to 4 times before the download gives up.

This is deliberately simpler than BitTorrent's rarest-first. In this system
every seeder holds the complete file, so no piece is rarer than another and
there is nothing for rarest-first to optimise; spreading load is the only
thing that matters.

### 6.3 Integrity checking

On upload, the file is read once, hashing each 512 KB piece individually
while the same bytes are fed into a whole-file hash. Both go to the tracker.

On download, **each piece is verified before it is written to disk**, so
corrupt data never reaches the output file. When all pieces are in, the
reassembled file is hashed again and compared against the whole-file hash
from the tracker. Only then is the download reported complete and the client
registered as a new seeder.

### 6.4 Memory use with large files

Only one 512 KB piece is held in memory per worker thread, and each verified
piece is written straight to its final offset with `pwrite`, which also means
workers never contend over a shared file position. Hashing streams the file
one piece at a time rather than loading it.

Measured: downloading a **200 MB** file used **8.7 MB** of resident memory.

---

## 7. Data structures and rationale

| Structure | Choice | Why |
|---|---|---|
| `users`, `groups` | `std::map<std::string, ...>` | Ordered by id, giving deterministic output for `list_groups`; O(log n) lookup is ample at this scale |
| `group_files` | `map<group, map<filename, FileInfo>>` | Mirrors how files are addressed (always group + name), so lookups are direct |
| members / requests / seeders | `map<user_id, Presence>` | Needs both membership *and* removal history, so a set is not enough — see tombstones above |
| `piece_hashes` | `std::vector<std::string>` | Indexed by piece number, which is exactly how it is used |
| Tracker state lock | one `std::mutex` for everything | Critical sections are short map operations; one lock removes any chance of lock-ordering deadlocks. The first thing to split if throughput ever mattered |
| Download counters | `std::atomic<int>` / `std::atomic<bool>` | Written by workers, read by the command loop, with no need for a lock |
| `SharedFiles` | `map` + `mutex` | Read by every peer request thread, written by uploads and finished downloads |

---

## 8. Assumptions

- User ids, group ids and file names contain **no spaces**, since the
  protocol is space-delimited.
- Files are shared under their **base name** (`/home/me/song.mp3` becomes
  `song.mp3`). Two different files with the same base name in the same group
  would collide; the second upload replaces the first.
- Passwords are stored and compared as plain text, matching the scope of the
  assignment. A real system would store a salted hash.
- All state is in memory. Stopping **both** trackers loses everything;
  stopping one is fully recoverable from the other.
- A user is assumed to log in from one client at a time.
- The last piece of a file may be shorter than 512 KB; every other piece is
  exactly 512 KB.
- Empty files cannot be shared (there would be no piece to transfer).

---

## 9. Implemented features and limitations

**Implemented**

- All user, group and file commands listed in section 3.
- Two trackers with immediate push plus periodic full-state synchronization,
  Lamport-clock conflict resolution and tombstoned deletions.
- Client failover: if the tracker in use dies, the client reconnects to the
  other one, replays its login and retries the request automatically.
- Multi-peer parallel downloads, up to 8 workers per download.
- Several files downloading **concurrently** while the prompt stays usable.
- SHA1 verification per piece and for the whole file; corrupt pieces are
  re-fetched from a different peer.
- A finished download automatically becomes a new seeder.
- Reliable I/O: every send and receive loops until complete, so partial
  transmissions are handled everywhere.
- Malformed network input is rejected with an error, never a crash.

**Limitations**

- State is in memory only; there is no persistence across a full shutdown of
  both trackers.
- Exactly two trackers are supported, as the specification requires.
- Piece selection spreads load but does not measure peer speed, so a slow
  peer is not avoided.
- An interrupted download restarts from the beginning; there is no resume.
- Passwords are stored in plain text.
- No encryption on any connection.

---

## 10. Testing

### Automated end-to-end tests

Three scripts were used during development; each starts real trackers and
clients and checks real output.

**Functional suite (23 checks, all passing)** — 2 trackers, 3 clients:

| Area | What is checked |
|---|---|
| Users and groups | create/login, create group, join request, `list_requests`, accept, `list_groups` |
| Files | upload, `list_files` with correct size |
| Download | multi-piece file downloads and its SHA1 matches the original |
| Small file | a 300 KB file (a single piece) downloads correctly |
| Progress format | `show_downloads` prints `[C] [group_id] filename` |
| Seeding | a client that finished a download serves it to a third client |
| Failover | tracker 1 is killed; the client reconnects to tracker 2 and still sees all groups and files |
| `stop_share`, `leave_group` | both succeed |
| Tracker recovery | tracker 1 is restarted empty and rebuilds its state from tracker 2 within one sync interval |
| Robustness | malformed addresses, non-numeric sizes, unknown commands and a network `quit` are all rejected without crashing |

**Stress suite:**

| Test | Result |
|---|---|
| Three files downloaded concurrently | all three SHA1-verified |
| 200 MB file | verified; client used 8.7 MB RSS |
| Seeder killed mid-session | remaining seeder serves the file, download completes |

**Concurrency proof:** two 150 MB downloads started together, observed
simultaneously in progress via `show_downloads`
(`[D] [g] x.bin (164/287 pieces)` and `[D] [g] y.bin (161/287 pieces)`), both
finishing with correct SHA1s.

### Memory and undefined behaviour

Both binaries were rebuilt with `-fsanitize=address,undefined` and a full
session was run (upload, concurrent download, stop_share, logout, clean
exit). **No leaks, no memory errors and no undefined behaviour were
reported.**

```sh
g++ -std=c++17 -g -fsanitize=address,undefined -pthread \
    client/*.cpp common/*.cpp -o client_asan
```

### Manual test procedure

1. Start both trackers and three clients on different ports.
2. Create users, a group, and accept two join requests.
3. Upload a small (<512 KB) and a large (>100 MB) file.
4. Download both from a second client; confirm with `sha1sum` that they match.
5. Start two downloads at once and run `show_downloads` — both appear as `[D]`.
6. Kill tracker 1 mid-session; confirm the client reports failover and
   commands keep working.
7. Restart tracker 1; after ~5 seconds confirm it answers correctly again.
8. Kill a seeder mid-download and confirm the transfer completes from the
   remaining peer.
