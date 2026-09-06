#ifndef TRACKER_H
#define TRACKER_H

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Tracker state and the synchronization model.
//
// WHY RECORDS CARRY A VERSION
// ---------------------------
// Two trackers accept changes independently, so when they exchange state we
// need a rule for "which copy wins". Each tracker keeps a logical clock (a
// counter). Every local change stamps the record with the next clock value
// and the tracker's own id. When merging, the record with the higher
// (version, tracker_id) wins - tracker_id only breaks ties between changes
// that happened at the same clock value. On receiving any record we also
// push our clock past the value we just saw, so a later local change is
// always numbered higher than anything we have already seen. This is a
// Lamport clock with last-writer-wins resolution.
//
// WHY DELETIONS ARE STORED, NOT ERASED
// ------------------------------------
// If "user left group" were implemented by erasing the entry, the deletion
// would be invisible to the other tracker: a full state exchange only lists
// what currently exists, so the peer would simply re-add the member it still
// remembers. Instead a removal sets present = false and keeps the record
// (a "tombstone"), so the deletion is a fact that can be versioned and
// shared like any other.
// ---------------------------------------------------------------------------

// A membership-style fact that can be added and later removed.
struct Presence {
    bool present = false;   // false = removed (tombstone)
    uint64_t version = 0;   // logical clock value of the last change
    int tracker_id = 0;     // which tracker made that change (tie-break)
};

struct User {
    std::string password;
    bool logged_in = false;
    // Where this user's client listens for piece requests. Only meaningful
    // while logged_in is true.
    std::string ip;
    int port = 0;
    uint64_t version = 0;
    int tracker_id = 0;
};

struct Group {
    std::string owner;
    bool deleted = false;
    uint64_t version = 0;
    int tracker_id = 0;

    std::map<std::string, Presence> members;  // user id -> membership
    std::map<std::string, Presence> requests; // user id -> pending join
};

struct FileInfo {
    std::string filename;
    size_t filesize = 0;
    std::string file_hash;                  // SHA1 of the whole file
    std::vector<std::string> piece_hashes;  // SHA1 of each 512 KB piece
    std::map<std::string, Presence> seeders; // user id -> currently sharing
};

// All tracker state, guarded by a single mutex.
//
// One mutex for everything is deliberate: the critical sections are short
// (map lookups and inserts) and a single lock removes any chance of two
// locks being taken in different orders, which is the usual source of
// deadlocks. If the tracker ever became a throughput bottleneck this is the
// first thing that would need finer-grained locking.
struct TrackerState {
    std::mutex mutex;

    std::map<std::string, User> users;
    std::map<std::string, Group> groups;
    // group id -> (file name -> file metadata)
    std::map<std::string, std::map<std::string, FileInfo>> group_files;

    uint64_t clock = 0; // logical clock, see the comment above
    int tracker_id = 0; // 1 or 2, from the command line

    // Address of the other tracker, used for synchronization.
    std::string peer_ip;
    int peer_port = 0;
};

extern TrackerState g_state;

// --- State operations (state.cpp) -----------------------------------------
//
// Every function below expects g_state.mutex to already be held by the
// caller. Keeping the locking in the command handlers (rather than inside
// each helper) means one command is applied as one atomic unit.

// Returns the next logical clock value for a locally originated change.
uint64_t next_version();

// True if the incoming (version, tracker) stamp is newer than the stored one.
bool is_newer(uint64_t new_version, int new_tracker,
              uint64_t old_version, int old_tracker);

// True if the group exists and has not been deleted.
bool group_exists(const std::string &group_id);

// True if user_id is currently a member of group_id.
bool is_member(const std::string &group_id, const std::string &user_id);

// Serializes the entire state as one record per line. Used both for the
// periodic full exchange and as the format for incremental updates.
std::vector<std::string> serialize_state();

// Applies one record line produced by serialize_state(). Unknown or
// malformed records are ignored rather than treated as fatal.
void apply_record(const std::string &record);

// --- Synchronization (sync.cpp) -------------------------------------------

// Sends one record to the peer tracker. Failures are ignored on purpose:
// if the peer is down, the periodic full exchange will deliver the change
// once it comes back.
void push_to_peer(const std::string &record);

// Applies a record locally, writes it to the peer, and is the single place
// every state change goes through. Caller must hold g_state.mutex.
void apply_and_push(const std::string &record);

// Runs forever: every SYNC_INTERVAL_SEC, asks the peer for its full state
// and merges it. This is what lets a tracker catch up after being offline.
void run_sync_loop();

#endif // TRACKER_H
