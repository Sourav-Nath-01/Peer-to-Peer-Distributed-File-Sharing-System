#ifndef TRACKER_H
#define TRACKER_H

#include <cstdint>
#include <string>
#include <unordered_map>
#include <map>
#include <mutex>
#include <vector>
using namespace std;

// A fact that can be asserted or retracted by either tracker replica,
// tagged with a Lamport clock value and the id of the replica that wrote
// it. Merge rule (see is_newer() in tracker.cpp): the record with the
// higher version wins; ties are broken by origin id. This is a simple
// per-fact last-writer-wins register, NOT full vector clocks - it can't
// distinguish "concurrent" from "causally ordered" writes, but it is
// enough to make merge deterministic and to let a delete (present=false)
// actually stick instead of being silently re-inserted by a stale peer,
// which is what "Phase 0" era sync could not do.
struct VersionedPresence {
    bool present = false;
    uint64_t version = 0;
    int origin = 0;
};

struct User {
    // PBKDF2-HMAC-SHA1 encoded hash (see common/crypto.h), never the
    // plaintext password. create_user/login are the only places that
    // ever see the plaintext.
    string password;
    bool logged_in = false;
    uint64_t version = 0;
    int origin = 0;
};

struct Group {
    string owner;
    // A group is retracted (owner left) rather than erased from the map,
    // so the retraction itself is a fact that can be versioned and
    // propagated - erasing it outright would make it invisible to a full
    // sync, which is exactly how "deleted state resurrects" happened
    // before.
    bool deleted = false;
    uint64_t version = 0;
    int origin = 0;
    unordered_map<string, VersionedPresence> members;
    unordered_map<string, VersionedPresence> requests;
};

struct FileInfo {
    string filename;
    string file_hash;
    size_t filesize = 0;
    vector<string> piece_hashes;
    // There is no delete_file operation, so file identity itself is a
    // plain last-write-wins upsert (no tombstone needed) - only who is
    // currently seeding it needs presence/version tracking.
    unordered_map<string, VersionedPresence> seeders;
};

class Tracker {
public:
    unordered_map<string, User> users;
    unordered_map<string, Group> groups;
    map<string, map<string, FileInfo>> group_files;
    mutex mtx;
    std::unordered_map<std::string, std::pair<std::string, int>> user_addr;

    // For inter-tracker synchronization.
    string peer_ip;
    int peer_port;
    int tracker_id = 0; // this replica's own id (1 or 2) - the LWW tiebreak

    // Lamport logical clock: bumped past every version this tracker has
    // ever originated or observed from a peer/its own WAL, so a version
    // this tracker mints next is always greater than anything it has
    // seen so far, from any source.
    uint64_t lamport_clock = 0;

    // Persistence (see the "Persistence (WAL + snapshot)" section of
    // tracker.cpp): an append-only log of every record this tracker has
    // applied, plus a periodic full-state snapshot so the log doesn't
    // grow forever and startup replay stays fast.
    string wal_path;
    string snapshot_path;
    int wal_fd = -1;
};
extern Tracker tracker;

#endif
