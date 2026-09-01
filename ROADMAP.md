# Roadmap

Working implementation plan for this project, kept in the repo so it
survives across sessions instead of living only in chat history. Update
this file as phases land — move a phase into "Done", correct anything
that changed shape during implementation, keep it honest.

Status at a glance:

| Phase | What | Status |
|---|---|---|
| 0 | Repo hygiene, critical bug fixes | **Done** — [`bdbe219`](../../commit/bdbe219) |
| 1 | Persistence, convergent replication, background downloads, resume | **Done** — [`36a47b1`](../../commit/36a47b1) |
| 2 | Rarest-first scheduling, choking | Not started |
| 3 | Raft consensus (replaces Lamport-LWW sync) | Not started |
| 4 | BLAKE3, content addressing, QUIC, Ed25519 identities | Not started |
| 5 | Kademlia DHT, NAT traversal, trackerless mode | Not started |

Full detail on Phases 0–1 (what shipped, what deviated from plan, how it
was verified) is in `README.md` under **Implementation notes** and
**Verified behavior** — this file does not repeat that, only the forward
plan.

---

## Phase 2 — Real BitTorrent algorithms

**Goal:** replace the round-robin piece scheduler (`next_needed_idx.fetch_add(1)`
in `run_download_worker`, `src/client/client.cpp`) with the actual
BitTorrent piece-selection and incentive mechanisms. This is the highest
ratio of visible improvement to lines of code in the whole project.

1. **Bitfield exchange on peer connect.** Right now a downloader only
   knows a peer *might* have a file (the tracker's seeder list), not
   which pieces. Add a `BITFIELD <filename>` request/response to the
   peer protocol (`protocol.h` verbs), answered from each client's own
   `file_paths`/piecemap state. Everything below depends on this.
2. **Rarest-first selection.** Once piece availability per peer is
   known, replace the flat `pieces_needed` vector with a priority order:
   count how many connected peers have each piece, fetch the
   least-available ones first. Reuses the existing `.piecemap` machinery
   from Phase 1 — the "which pieces do I still need" logic barely
   changes, only the order workers pull from `pieces_needed` does.
3. **Endgame mode.** Near completion (e.g. last 5% of pieces), request
   the remaining pieces from every peer that has them simultaneously,
   accept the first to arrive, cancel/ignore the rest. Prevents one slow
   peer from holding up the tail of a transfer.
4. **Choking / tit-for-tat.** Track per-peer upload throughput on the
   *seeding* side (the piece-server thread in `start_listener`) over a
   rolling window; only serve REQUEST_PIECE to the top N peers by
   reciprocity, plus one rotating "optimistic unchoke" every ~30s. This
   is the actual incentive mechanism BitTorrent depends on, not just an
   optimization.

**Benchmark to produce:** swarm completion time, round-robin vs.
rarest-first, at increasing peer counts, on the Docker/`tc netem`
testbed described under Phase 2's "Proof" work below. This is the
number worth putting in the README.

---

## Phase 3 — Raft (replaces the Lamport-LWW tracker sync)

**Goal:** the current tracker replication (`tracker.cpp`: Lamport clock +
`VersionedPresence`, documented in README as deliberately *not* full
consensus) gets replaced with an actual from-scratch Raft implementation.
This is the single highest-signal phase for a resume — implemented
correctly it demonstrates real distributed-systems depth rather than
"took a class on it."

1. **Leader election.** Randomized election timeouts, `RequestVote` RPC,
   term numbers. Scale from 2 replicas to 3–5 (`config/tracker_info.txt`
   already supports N trackers via line index; the current code
   hardcodes a single "peer" — this needs generalizing to a peer list).
2. **Log replication.** `AppendEntries` RPC, commit index advancement.
   The existing WAL format (`data/tracker<N>/state.wal`, one record per
   line) is *already* the right shape for a Raft log — reuse it as the
   log storage, just add term numbers per entry and replace
   "propagate to the one peer" with "replicate to a majority."
3. **Snapshotting / log compaction.** The Phase 1 snapshot mechanism
   (`write_snapshot_locked`, every 20s) already does this in spirit;
   extend it to Raft's `InstallSnapshot` RPC for a follower that's
   fallen far behind.
4. **Membership change.** Joint consensus or single-server changes, so
   the cluster can grow/shrink without a full restart.
5. **Client redirect.** `src/client/client.cpp`'s `connect_with_failover`
   currently just tries trackers in list order; extend it to follow a
   `NOT_LEADER` redirect so writes always land on the actual leader.

**What gets deleted:** `sync_with_peer`, `propagate_to_peer`, and the
Lamport-clock `is_newer`/`observe_version_locked` merge logic in
`tracker.cpp` — Raft's log is the single source of truth, there's no
more "merge two independently-mutated copies" problem to solve.

**Testing:** kill the leader mid-write and confirm election completes
and the write isn't lost; partition a minority and confirm the majority
keeps serving; kill a follower, let it fall behind past the snapshot
horizon, confirm `InstallSnapshot` catches it up.

---

## Phase 4 — Modern transport and content addressing

1. **BLAKE3** replaces SHA1 for piece/file hashing (`src/common/sha1.*`
   stays for the PBKDF2 password-hashing primitive, which is a separate,
   still-fine use — only the integrity-hashing call sites in
   `client.cpp`'s `compute_piece_hashes`/`sha1_hex_file` move to BLAKE3).
   BLAKE3 is a Merkle tree natively, which unlocks per-block streaming
   verification for free.
2. **Content addressing.** Identify a file by its Merkle root instead of
   `filename` — removes the filename-collision surface entirely
   (`file_paths` in `client.cpp` is currently keyed on bare filename) and
   gives deduplication across groups for free.
3. **QUIC for peer transport**, replacing the raw TCP `REQUEST_PIECE`
   protocol in `start_listener`/`request_piece_from_peer`. Removes the
   per-piece TCP handshake cost and head-of-line blocking.
4. **Ed25519 peer identities.** A peer becomes a keypair, not just an
   `ip:port` — sign tracker announcements so a peer can't register an
   address it doesn't control.

---

## Phase 5 — Go trackerless

1. **Kademlia DHT** for peer discovery keyed on the Phase 4 content
   hash — XOR distance, k-buckets, iterative `FIND_NODE`/`FIND_VALUE`.
   Keep the tracker as an optional bootstrap node rather than removing
   it outright.
2. **NAT traversal** — STUN-style address discovery, hole punching, relay
   fallback. This is the unglamorous work that makes a demo across two
   real home networks possible.
3. **Peer exchange (PEX)** so swarm membership propagates peer-to-peer
   once the DHT lookup has happened once.
4. Optional: Reed–Solomon erasure coding instead of plain seed
   replication.

---

## Proof work (do alongside Phase 2 onward)

Not a phase of its own — infrastructure that makes every later phase's
claims verifiable rather than asserted:

- Docker Compose testbed: N trackers + M peers on a bridge network, with
  `tc netem` for injected latency/loss, brought up with one command.
- ASan/UBSan/TSan + libFuzzer on the protocol parsers, in CI.
- A small live dashboard (WebSocket feed from the running processes)
  showing swarm topology, per-peer bitfields, and (once Phase 3 lands)
  the current Raft leader — this is what makes a recording/demo watchable
  instead of a wall of terminal text.

## Deliberately out of scope

Kept here so it isn't re-litigated every session: no blockchain
incentive layer, no LLM feature bolted onto the transfer path, no
Kubernetes (nothing to orchestrate at this scale), no Rust rewrite
(finish this in C++ first). See README "Roadmap" section for the
one-line reasoning on each if it comes up again.
