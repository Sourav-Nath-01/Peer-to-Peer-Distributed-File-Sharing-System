#include "tracker.h"
#include "../common/protocol.h"

#include <iostream>

TrackerState g_state;

// ---------------------------------------------------------------------------
// RECORD FORMAT
//
// The same one-line-per-fact format is used for three different jobs:
//   1. the periodic full state exchange between trackers,
//   2. incremental "this just changed" pushes to the peer tracker,
//   3. applying either of the above.
//
// Using one format for all three means there is a single parser to get
// right, and an incremental update is literally one line out of what a full
// exchange would have sent.
//
//   USER    <id> <password> <logged_in> <ip> <port> <ver> <tracker>
//   GROUP   <id> <owner> <deleted> <ver> <tracker>
//   MEMBER  <group> <user> <present> <ver> <tracker>
//   REQUEST <group> <user> <present> <ver> <tracker>
//   FILE    <group> <name> <size> <file_hash> <piece_hash>...
//   SEEDER  <group> <name> <user> <present> <ver> <tracker>
//
// Fields never contain spaces: user/group ids and file names are single
// tokens, and hashes are hex. That keeps parsing to a simple split.
// ---------------------------------------------------------------------------

uint64_t next_version() {
    return ++g_state.clock;
}

bool is_newer(uint64_t new_version, int new_tracker,
              uint64_t old_version, int old_tracker) {
    if (new_version != old_version) return new_version > old_version;
    return new_tracker > old_tracker;
}

bool group_exists(const std::string &group_id) {
    auto it = g_state.groups.find(group_id);
    return it != g_state.groups.end() && !it->second.deleted;
}

bool is_member(const std::string &group_id, const std::string &user_id) {
    auto group = g_state.groups.find(group_id);
    if (group == g_state.groups.end() || group->second.deleted) return false;

    auto member = group->second.members.find(user_id);
    return member != group->second.members.end() && member->second.present;
}

// Advances our clock past any value we have seen, so the next local change
// is numbered higher than anything already known to either tracker.
static void observe_clock(uint64_t seen) {
    if (seen > g_state.clock) g_state.clock = seen;
}

// Shared merge step for the three Presence-based record types.
static void merge_presence(std::map<std::string, Presence> &table,
                           const std::string &key, bool present,
                           uint64_t version, int tracker_id) {
    Presence &slot = table[key];
    if (is_newer(version, tracker_id, slot.version, slot.tracker_id)) {
        slot.present = present;
        slot.version = version;
        slot.tracker_id = tracker_id;
    }
}

std::vector<std::string> serialize_state() {
    std::vector<std::string> records;

    for (const auto &entry : g_state.users) {
        const User &u = entry.second;
        records.push_back("USER " + entry.first + " " + u.password + " " +
                          (u.logged_in ? "1" : "0") + " " +
                          (u.ip.empty() ? "-" : u.ip) + " " +
                          std::to_string(u.port) + " " +
                          std::to_string(u.version) + " " +
                          std::to_string(u.tracker_id));
    }

    for (const auto &entry : g_state.groups) {
        const Group &g = entry.second;
        records.push_back("GROUP " + entry.first + " " + g.owner + " " +
                          (g.deleted ? "1" : "0") + " " +
                          std::to_string(g.version) + " " +
                          std::to_string(g.tracker_id));

        // Tombstones (present == false) are serialized too, otherwise the
        // peer would never learn that a member was removed.
        for (const auto &m : g.members) {
            records.push_back("MEMBER " + entry.first + " " + m.first + " " +
                              (m.second.present ? "1" : "0") + " " +
                              std::to_string(m.second.version) + " " +
                              std::to_string(m.second.tracker_id));
        }
        for (const auto &r : g.requests) {
            records.push_back("REQUEST " + entry.first + " " + r.first + " " +
                              (r.second.present ? "1" : "0") + " " +
                              std::to_string(r.second.version) + " " +
                              std::to_string(r.second.tracker_id));
        }
    }

    for (const auto &group_entry : g_state.group_files) {
        for (const auto &file_entry : group_entry.second) {
            const FileInfo &f = file_entry.second;

            // Piece hashes travel with the file record. Without them a
            // client that failed over to this tracker could not verify
            // anything it downloaded.
            std::string line = "FILE " + group_entry.first + " " + f.filename +
                               " " + std::to_string(f.filesize) + " " +
                               f.file_hash;
            for (const auto &hash : f.piece_hashes) line += " " + hash;
            records.push_back(line);

            for (const auto &s : f.seeders) {
                records.push_back("SEEDER " + group_entry.first + " " +
                                  f.filename + " " + s.first + " " +
                                  (s.second.present ? "1" : "0") + " " +
                                  std::to_string(s.second.version) + " " +
                                  std::to_string(s.second.tracker_id));
            }
        }
    }

    return records;
}

void apply_record(const std::string &record) {
    std::vector<std::string> f = proto::split(record);
    if (f.empty()) return;

    const std::string &type = f[0];

    if (type == "USER" && f.size() == 8) {
        int port = 0, tracker_id = 0;
        size_t version = 0;
        if (!proto::parse_int(f[5], port)) return;
        if (!proto::parse_size(f[6], version)) return;
        if (!proto::parse_int(f[7], tracker_id)) return;
        observe_clock(version);

        User &u = g_state.users[f[1]];
        if (is_newer(version, tracker_id, u.version, u.tracker_id)) {
            u.password = f[2];
            u.logged_in = (f[3] == "1");
            u.ip = (f[4] == "-") ? "" : f[4];
            u.port = port;
            u.version = version;
            u.tracker_id = tracker_id;
        }

    } else if (type == "GROUP" && f.size() == 6) {
        size_t version = 0;
        int tracker_id = 0;
        if (!proto::parse_size(f[4], version)) return;
        if (!proto::parse_int(f[5], tracker_id)) return;
        observe_clock(version);

        Group &g = g_state.groups[f[1]];
        if (is_newer(version, tracker_id, g.version, g.tracker_id)) {
            g.owner = f[2];
            g.deleted = (f[3] == "1");
            g.version = version;
            g.tracker_id = tracker_id;
        }

    } else if ((type == "MEMBER" || type == "REQUEST") && f.size() == 6) {
        size_t version = 0;
        int tracker_id = 0;
        if (!proto::parse_size(f[4], version)) return;
        if (!proto::parse_int(f[5], tracker_id)) return;
        observe_clock(version);

        Group &g = g_state.groups[f[1]];
        auto &table = (type == "MEMBER") ? g.members : g.requests;
        merge_presence(table, f[2], f[3] == "1", version, tracker_id);

    } else if (type == "FILE" && f.size() >= 5) {
        size_t filesize = 0;
        if (!proto::parse_size(f[3], filesize)) return;

        // File metadata is immutable once uploaded (a re-upload of the same
        // name carries identical hashes), so it needs no version stamp.
        FileInfo &file = g_state.group_files[f[1]][f[2]];
        file.filename = f[2];
        file.filesize = filesize;
        file.file_hash = f[4];
        file.piece_hashes.assign(f.begin() + 5, f.end());

    } else if (type == "SEEDER" && f.size() == 7) {
        size_t version = 0;
        int tracker_id = 0;
        if (!proto::parse_size(f[5], version)) return;
        if (!proto::parse_int(f[6], tracker_id)) return;
        observe_clock(version);

        FileInfo &file = g_state.group_files[f[1]][f[2]];
        if (file.filename.empty()) file.filename = f[2];
        merge_presence(file.seeders, f[3], f[4] == "1", version, tracker_id);
    }
    // Anything else is from a newer/older protocol version: ignore it
    // rather than crashing the tracker.
}
