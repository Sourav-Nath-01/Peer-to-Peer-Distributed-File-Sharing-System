#include "tracker.h"
#include "../common/protocol.h"
#include "../common/crypto.h"
#include <iostream>
#include <thread>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <cstdio>
#include <cstring>
#include <vector>

Tracker tracker;
using namespace std;
namespace verb = protocol::verb;

vector<string> split(const string &s) {
    vector<string> tokens;
    size_t start = 0;
    while (start < s.size()) {
        while (start < s.size() && s[start] == ' ')
            start++;
        if (start >= s.size()) break;

        size_t end = start;
        while (end < s.size() && s[end] != ' ')
            end++;

        tokens.push_back(s.substr(start, end - start));
        start = end;
    }
    return tokens;
}

vector<string> split_lines(const string &s) {
    vector<string> lines;
    size_t start = 0;
    while (start < s.size()) {
        size_t end = s.find('\n', start);
        if (end == string::npos) end = s.size();
        if (end > start)
            lines.push_back(s.substr(start, end - start));
        start = end + 1;
    }
    return lines;
}

// ---------------------------------------------------------------------
// Lamport clock + last-writer-wins merge rule
// ---------------------------------------------------------------------
// Every mutable fact (is this user logged in, is this group deleted, is
// this user a member/requester/seeder) carries a (version, origin) pair.
// The record with the higher version wins a merge; a tie is broken by
// origin id. Applying a record - whether it came from a peer's real-time
// push, a peer's full-state pull, or our own WAL on restart - always
// goes through the same comparison, so there is exactly one place that
// decides what "the current state of a fact" means.
bool is_newer(uint64_t new_version, int new_origin, uint64_t old_version, int old_origin) {
    if (new_version != old_version) return new_version > old_version;
    return new_origin > old_origin;
}

// Caller must hold tracker.mtx. Advances the local clock past any version
// this tracker has observed from any source, so the next version it mints
// is guaranteed greater than anything seen so far.
void observe_version_locked(uint64_t remote_version) {
    if (remote_version > tracker.lamport_clock) tracker.lamport_clock = remote_version;
}

// Caller must hold tracker.mtx.
uint64_t next_version_locked() {
    return ++tracker.lamport_clock;
}

bool group_exists_locked(const string &gid) {
    auto it = tracker.groups.find(gid);
    return it != tracker.groups.end() && !it->second.deleted;
}

// ---------------------------------------------------------------------
// Applying records
// ---------------------------------------------------------------------
// One textual format serves three roles: a single real-time SYNC event
// ("SYNC <record>"), a full-state snapshot (many records, newline
// separated - see serialize_state_locked), and the on-disk WAL (the
// exact same records, replayed in the order they were written). All
// three are parsed by the same function, so there is no second format to
// keep in sync with the first.
//
// Record grammar (fields beyond the identifying key are version-guarded
// via VersionedPresence/deleted+version+origin, except FILE and ADDR
// which have no delete operation and are plain upserts):
//   USER    <uid> <passhash> <logged:0|1> <version> <origin>
//   ADDR    <uid> <ip> <port>
//   GROUP   <gid> <owner> <deleted:0|1> <version> <origin>
//   MEMBER  <gid> <uid> <present:0|1> <version> <origin>
//   REQUEST <gid> <uid> <present:0|1> <version> <origin>
//   FILE    <gid> <fname> <filesize> <filehash> [piecehash...]
//   SEEDER  <gid> <fname> <uid> <present:0|1> <version> <origin>
void apply_serialized_state_locked(const string &data) {
    vector<string> lines = split_lines(data);

    for (auto &line : lines) {
        vector<string> tokens = split(line);
        if (tokens.empty()) continue;

        try {
            if (tokens[0] == "USER" && tokens.size() >= 6) {
                string uid = tokens[1];
                string passhash = tokens[2];
                bool logged = stoi(tokens[3]) != 0;
                uint64_t version = stoull(tokens[4]);
                int origin = stoi(tokens[5]);
                observe_version_locked(version);

                User &u = tracker.users[uid];
                if (is_newer(version, origin, u.version, u.origin)) {
                    u.password = passhash;
                    u.logged_in = logged;
                    u.version = version;
                    u.origin = origin;
                }
            }
            else if (tokens[0] == "ADDR" && tokens.size() >= 4) {
                string uid = tokens[1];
                string ip = tokens[2];
                int port = stoi(tokens[3]);
                tracker.user_addr[uid] = {ip, port};
            }
            else if (tokens[0] == "GROUP" && tokens.size() >= 6) {
                string gid = tokens[1];
                string owner = tokens[2];
                bool deleted = stoi(tokens[3]) != 0;
                uint64_t version = stoull(tokens[4]);
                int origin = stoi(tokens[5]);
                observe_version_locked(version);

                Group &g = tracker.groups[gid];
                if (is_newer(version, origin, g.version, g.origin)) {
                    if (!deleted) g.owner = owner;
                    g.deleted = deleted;
                    g.version = version;
                    g.origin = origin;
                }
            }
            else if (tokens[0] == "MEMBER" && tokens.size() >= 6) {
                string gid = tokens[1], uid = tokens[2];
                bool present = stoi(tokens[3]) != 0;
                uint64_t version = stoull(tokens[4]);
                int origin = stoi(tokens[5]);
                observe_version_locked(version);

                VersionedPresence &vp = tracker.groups[gid].members[uid];
                if (is_newer(version, origin, vp.version, vp.origin)) {
                    vp.present = present;
                    vp.version = version;
                    vp.origin = origin;
                }
            }
            else if (tokens[0] == "REQUEST" && tokens.size() >= 6) {
                string gid = tokens[1], uid = tokens[2];
                bool present = stoi(tokens[3]) != 0;
                uint64_t version = stoull(tokens[4]);
                int origin = stoi(tokens[5]);
                observe_version_locked(version);

                VersionedPresence &vp = tracker.groups[gid].requests[uid];
                if (is_newer(version, origin, vp.version, vp.origin)) {
                    vp.present = present;
                    vp.version = version;
                    vp.origin = origin;
                }
            }
            else if (tokens[0] == "FILE" && tokens.size() >= 4) {
                string gid = tokens[1], fname = tokens[2];
                size_t fsize = stoull(tokens[3]);
                FileInfo &f = tracker.group_files[gid][fname];
                f.filename = fname;
                f.filesize = fsize;
                if (tokens.size() >= 5) {
                    f.file_hash = tokens[4];
                    if (tokens.size() > 5) {
                        f.piece_hashes.assign(tokens.begin() + 5, tokens.end());
                    }
                }
            }
            else if (tokens[0] == "SEEDER" && tokens.size() >= 7) {
                string gid = tokens[1], fname = tokens[2], uid = tokens[3];
                bool present = stoi(tokens[4]) != 0;
                uint64_t version = stoull(tokens[5]);
                int origin = stoi(tokens[6]);
                observe_version_locked(version);

                VersionedPresence &vp = tracker.group_files[gid][fname].seeders[uid];
                if (is_newer(version, origin, vp.version, vp.origin)) {
                    vp.present = present;
                    vp.version = version;
                    vp.origin = origin;
                }
            }
        } catch (const std::exception &e) {
            cerr << "[sync] Skipping malformed record: \"" << line << "\" (" << e.what() << ")\n";
            continue;
        }
    }
}

void apply_serialized_state(const string &data) {
    lock_guard<mutex> lock(tracker.mtx);
    apply_serialized_state_locked(data);
}

string serialize_state_locked() {
    string data;

    for (auto &kv : tracker.users) {
        auto &u = kv.second;
        data += "USER " + kv.first + " " + u.password + " " + (u.logged_in ? "1" : "0") + " " +
                to_string(u.version) + " " + to_string(u.origin) + "\n";
    }

    for (auto &kv : tracker.user_addr) {
        data += "ADDR " + kv.first + " " + kv.second.first + " " + to_string(kv.second.second) + "\n";
    }

    for (auto &kv : tracker.groups) {
        auto &g = kv.second;
        data += "GROUP " + kv.first + " " + g.owner + " " + (g.deleted ? "1" : "0") + " " +
                to_string(g.version) + " " + to_string(g.origin) + "\n";
        for (auto &m : g.members) {
            data += "MEMBER " + kv.first + " " + m.first + " " + (m.second.present ? "1" : "0") + " " +
                    to_string(m.second.version) + " " + to_string(m.second.origin) + "\n";
        }
        for (auto &r : g.requests) {
            data += "REQUEST " + kv.first + " " + r.first + " " + (r.second.present ? "1" : "0") + " " +
                    to_string(r.second.version) + " " + to_string(r.second.origin) + "\n";
        }
    }

    for (auto &gkv : tracker.group_files) {
        string gid = gkv.first;
        for (auto &fkv : gkv.second) {
            auto &f = fkv.second;
            data += "FILE " + gid + " " + f.filename + " " + to_string(f.filesize) + " " + f.file_hash;
            for (auto &h : f.piece_hashes) data += " " + h;
            data += "\n";
            for (auto &s : f.seeders) {
                data += "SEEDER " + gid + " " + f.filename + " " + s.first + " " + (s.second.present ? "1" : "0") +
                        " " + to_string(s.second.version) + " " + to_string(s.second.origin) + "\n";
            }
        }
    }
    return data;
}

string serialize_state() {
    lock_guard<mutex> lock(tracker.mtx);
    return serialize_state_locked();
}

// ---------------------------------------------------------------------
// Persistence (WAL + snapshot)
// ---------------------------------------------------------------------
// The on-disk format is the same record lines used everywhere else: the
// WAL is an append-only log of every record this tracker has applied (in
// the order it applied them), and a snapshot is one serialize_state_locked()
// dump. Recovery replays the snapshot, then the WAL written since that
// snapshot, through the exact same version-guarded apply_serialized_state
// used for peer sync - there is no separate persistence format to keep in
// sync with the replication format, and replay is naturally idempotent
// (re-applying a record whose version is not newer than what's already
// there is a no-op).

void ensure_dir(const string &path) {
    mkdir(path.c_str(), 0755); // ignore EEXIST - directory already there is fine
}

string read_whole_file(const string &path) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) return "";
    string data;
    char buf[65536];
    ssize_t n;
    while ((n = read(fd, buf, sizeof(buf))) > 0) data.append(buf, n);
    close(fd);
    return data;
}

void write_all(int fd, const string &data) {
    size_t off = 0;
    while (off < data.size()) {
        ssize_t w = write(fd, data.data() + off, data.size() - off);
        if (w <= 0) break;
        off += (size_t)w;
    }
}

// Caller must hold tracker.mtx.
void wal_append_locked(const string &record) {
    if (tracker.wal_fd < 0) return;
    write_all(tracker.wal_fd, record + "\n");
}

// Applies a record, appends it to the WAL, and pushes it to the peer
// tracker - the single path every state-changing command goes through so
// "what does this record mean" is decided in exactly one place
// (apply_serialized_state_locked) regardless of whether the mutation
// originated locally or remotely. Caller must hold tracker.mtx.
void apply_and_persist_and_propagate_locked(const string &record);

// Caller must hold tracker.mtx. Rotates the WAL into a fresh snapshot:
// write the snapshot to a temp file, fsync, rename over the old one
// (atomic on the same filesystem), then do the same for a fresh empty
// WAL. If the process dies between the two renames, the next startup
// just replays a WAL that's already redundant with the snapshot it
// followed - safe, since replay is idempotent.
void write_snapshot_locked() {
    string snap_tmp = tracker.snapshot_path + ".tmp";
    int fd = open(snap_tmp.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd >= 0) {
        write_all(fd, serialize_state_locked());
        fsync(fd);
        close(fd);
        rename(snap_tmp.c_str(), tracker.snapshot_path.c_str());
    }

    if (tracker.wal_fd >= 0) {
        close(tracker.wal_fd);
        tracker.wal_fd = -1;
    }
    string wal_tmp = tracker.wal_path + ".tmp";
    int wfd = open(wal_tmp.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (wfd >= 0) {
        fsync(wfd);
        close(wfd);
        rename(wal_tmp.c_str(), tracker.wal_path.c_str());
    }
    tracker.wal_fd = open(tracker.wal_path.c_str(), O_CREAT | O_WRONLY | O_APPEND, 0644);
}

void snapshot_thread_fn() {
    while (true) {
        sleep(protocol::TRACKER_SNAPSHOT_INTERVAL_SEC);
        lock_guard<mutex> lock(tracker.mtx);
        write_snapshot_locked();
    }
}

// Runs once at startup, before the tracker accepts any connections.
void load_persisted_state() {
    string snap = read_whole_file(tracker.snapshot_path);
    if (!snap.empty()) {
        cout << "[persistence] Loaded snapshot " << tracker.snapshot_path << "\n";
        apply_serialized_state(snap);
    }
    string wal = read_whole_file(tracker.wal_path);
    if (!wal.empty()) {
        cout << "[persistence] Replaying WAL " << tracker.wal_path << "\n";
        apply_serialized_state(wal);
    }

    lock_guard<mutex> lock(tracker.mtx);
    tracker.wal_fd = open(tracker.wal_path.c_str(), O_CREAT | O_WRONLY | O_APPEND, 0644);
}

// ---------------------------------------------------------------------
// Inter-tracker replication (real-time push + periodic full pull)
// ---------------------------------------------------------------------

void sync_with_peer() {
    while (true) {
        int sockfd = socket(AF_INET, SOCK_STREAM, 0);
        if (sockfd < 0) { sleep(protocol::TRACKER_SYNC_RETRY_SEC); continue; }

        sockaddr_in peer_addr{};
        peer_addr.sin_family = AF_INET;
        peer_addr.sin_port = htons(tracker.peer_port);
        inet_pton(AF_INET, tracker.peer_ip.c_str(), &peer_addr.sin_addr);

        if (connect(sockfd, (sockaddr*)&peer_addr, sizeof(peer_addr)) < 0) {
            close(sockfd);
            sleep(protocol::TRACKER_SYNC_RETRY_SEC);
            continue;
        }

        string msg = string(verb::SYNC_FULL_REQUEST) + "\n";
        send(sockfd, msg.c_str(), msg.size(), 0);

        string state;
        char buffer[protocol::CONTROL_BUFFER_SIZE];
        int n;
        while ((n = recv(sockfd, buffer, sizeof(buffer) - 1, 0)) > 0) {
            state.append(buffer, n);
        }
        if (!state.empty()) {
            apply_serialized_state(state);
        }

        close(sockfd);
        sleep(protocol::TRACKER_SYNC_INTERVAL_SEC);
    }
}

void propagate_to_peer(const string &msg) {
    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) return;

    sockaddr_in peer_addr{};
    peer_addr.sin_family = AF_INET;
    peer_addr.sin_port = htons(tracker.peer_port);
    inet_pton(AF_INET, tracker.peer_ip.c_str(), &peer_addr.sin_addr);

    if (connect(sockfd, (sockaddr*)&peer_addr, sizeof(peer_addr)) < 0) {
        close(sockfd);
        return;
    }

    string out = msg + "\n";
    send(sockfd, out.c_str(), out.size(), 0);

    close(sockfd);
}

void apply_and_persist_and_propagate_locked(const string &record) {
    apply_serialized_state_locked(record);
    wal_append_locked(record);
    propagate_to_peer("SYNC " + record);
}

// ---------------------------------------------------------------------
// Client control connection
// ---------------------------------------------------------------------

void handle_client(int client_sock) {
    string read_buffer;
    char buf[protocol::CONTROL_BUFFER_SIZE];
    string logged_in_userid = "";

    while (true) {
        int n = read(client_sock, buf, sizeof(buf) - 1);
        if (n <= 0) break;

        read_buffer.append(buf, n);

        size_t pos;
        while ((pos = read_buffer.find('\n')) != string::npos) {
            string cmd = read_buffer.substr(0, pos);
            read_buffer.erase(0, pos + 1);

            if (cmd.empty()) continue;

            cout << "Received from [" << (logged_in_userid.empty() ? "anonymous" : logged_in_userid) << "]: " << cmd << "\n";

            vector<string> tokens = split(cmd);
            string reply;

            if (tokens.empty()) {
                reply = "Error: Empty command";
            }

            else if (tokens[0] == verb::SYNC_FULL_REQUEST) {
                string state = serialize_state();
                if (!state.empty()) {
                    write(client_sock, state.c_str(), state.size());
                }
                // Close immediately so the peer's recv-until-EOF loop in
                // sync_with_peer() actually terminates instead of hanging.
                close(client_sock);
                return;
            }
            else if (tokens[0] == verb::SYNC) {
                if (cmd.size() > 5) {
                    string payload = cmd.substr(5);
                    apply_serialized_state(payload);
                }
                continue;
            }

            else if (tokens[0] == verb::CREATE_USER) {
                if (tokens.size() != 3) reply = "Usage: create_user <userid> <password>";
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string userid = tokens[1], password = tokens[2];
                    if (tracker.users.count(userid)) reply = "Error: User already exists";
                    else {
                        string password_hash = crypto::hash_password(password);
                        uint64_t v = next_version_locked();
                        apply_and_persist_and_propagate_locked(
                            "USER " + userid + " " + password_hash + " 0 " + to_string(v) + " " + to_string(tracker.tracker_id));
                        reply = "User created successfully";
                    }
                }
            }
            else if (tokens[0] == verb::LOGIN) {
                if (tokens.size() != 4) {
                    reply = "Usage: login <userid> <password>";
                } else {
                    string userid = tokens[1];
                    string password = tokens[2];
                    string client_listen_addr = tokens[3];

                    lock_guard<mutex> lock(tracker.mtx);
                    if (!tracker.users.count(userid)) {
                        reply = "Error: No such user";
                    } else if (!crypto::verify_password(password, tracker.users[userid].password)) {
                        reply = "Error: Invalid password";
                    } else {
                        size_t colon_pos = client_listen_addr.find(':');
                        int port = -1;
                        bool parse_ok = colon_pos != string::npos;
                        string ip;
                        if (parse_ok) {
                            ip = client_listen_addr.substr(0, colon_pos);
                            try {
                                port = stoi(client_listen_addr.substr(colon_pos + 1));
                            } catch (const std::exception &) {
                                parse_ok = false;
                            }
                        }

                        if (!parse_ok) {
                            reply = "Error: Invalid address format from client on login";
                        } else {
                            logged_in_userid = userid;
                            string passhash = tracker.users[userid].password;
                            uint64_t v = next_version_locked();
                            apply_and_persist_and_propagate_locked(
                                "USER " + userid + " " + passhash + " 1 " + to_string(v) + " " + to_string(tracker.tracker_id));
                            apply_and_persist_and_propagate_locked(
                                "ADDR " + userid + " " + ip + " " + to_string(port));
                            reply = "Login successful";
                        }
                    }
                }
            }

            else if (tokens[0] == verb::LOGOUT) {
                if (tokens.size() != 1) {
                    reply = "Usage: logout";
                } else if (logged_in_userid.empty()) {
                    reply = "Error: You are not logged in";
                } else {
                    lock_guard<mutex> lock(tracker.mtx);

                    if (tracker.users.count(logged_in_userid)) {
                        string passhash = tracker.users[logged_in_userid].password;
                        uint64_t v = next_version_locked();
                        apply_and_persist_and_propagate_locked(
                            "USER " + logged_in_userid + " " + passhash + " 0 " + to_string(v) + " " + to_string(tracker.tracker_id));
                    }

                    for (auto &group_pair : tracker.group_files) {
                        for (auto &file_pair : group_pair.second) {
                            auto &seeders = file_pair.second.seeders;
                            auto it = seeders.find(logged_in_userid);
                            if (it != seeders.end() && it->second.present) {
                                uint64_t v = next_version_locked();
                                apply_and_persist_and_propagate_locked(
                                    "SEEDER " + group_pair.first + " " + file_pair.first + " " + logged_in_userid +
                                    " 0 " + to_string(v) + " " + to_string(tracker.tracker_id));
                            }
                        }
                    }

                    reply = "Logout successful";
                    logged_in_userid = "";
                }
            }
            else if (tokens[0] == verb::CREATE_GROUP) {
                if (tokens.size() != 2) reply = "Usage: create_group <groupid>";
                else if (logged_in_userid.empty()) reply = "Error: You must be logged in to create a group.";
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1];
                    if (group_exists_locked(groupid)) reply = "Error: Group already exists";
                    else {
                        string owner = logged_in_userid;
                        uint64_t v1 = next_version_locked();
                        apply_and_persist_and_propagate_locked(
                            "GROUP " + groupid + " " + owner + " 0 " + to_string(v1) + " " + to_string(tracker.tracker_id));
                        uint64_t v2 = next_version_locked();
                        apply_and_persist_and_propagate_locked(
                            "MEMBER " + groupid + " " + owner + " 1 " + to_string(v2) + " " + to_string(tracker.tracker_id));
                        reply = "Group created successfully";
                    }
                }
            }
            else if (tokens[0] == verb::JOIN_GROUP) {
                if (tokens.size() != 2) {
                    reply = "Usage: join_group <groupid>";
                }
                else if (logged_in_userid.empty()) {
                    reply = "Error: You must be logged in to join a group.";
                }
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1];
                    string userid_requesting = logged_in_userid;

                    if (!group_exists_locked(groupid)) {
                        reply = "Error: Group does not exist";
                    } else {
                        uint64_t v = next_version_locked();
                        apply_and_persist_and_propagate_locked(
                            "REQUEST " + groupid + " " + userid_requesting + " 1 " + to_string(v) + " " + to_string(tracker.tracker_id));
                        reply = "Join request sent";
                    }
                }
            }
            else if (tokens[0] == verb::LEAVE_GROUP) {
                if (tokens.size() != 2) reply = "Usage: leave_group <groupid>";
                else if (logged_in_userid.empty()) reply = "Error: You must be logged in to leave a group.";
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1];
                    string userid = logged_in_userid;
                    if (!group_exists_locked(groupid)) reply = "Error: Group does not exist";
                    else {
                        Group &g = tracker.groups[groupid];
                        auto mit = g.members.find(userid);
                        bool is_member = mit != g.members.end() && mit->second.present;
                        if (!is_member) reply = "Error: User not in group";
                        else {
                            string owner = g.owner;
                            uint64_t v1 = next_version_locked();
                            apply_and_persist_and_propagate_locked(
                                "MEMBER " + groupid + " " + userid + " 0 " + to_string(v1) + " " + to_string(tracker.tracker_id));

                            if (owner == userid) {
                                uint64_t v2 = next_version_locked();
                                apply_and_persist_and_propagate_locked(
                                    "GROUP " + groupid + " " + owner + " 1 " + to_string(v2) + " " + to_string(tracker.tracker_id));
                                reply = "Owner left, group deleted";
                            } else {
                                reply = "Left group successfully";
                            }
                        }
                    }
                }
            }
            else if (tokens[0] == verb::LIST_GROUPS) {
                lock_guard<mutex> lock(tracker.mtx);
                string body;
                for (auto const& [groupid, group] : tracker.groups) {
                    if (group.deleted) continue;
                    body += "- " + groupid + "\n";
                }
                reply = body.empty() ? "No groups available\n" : ("Groups:\n" + body);
            }
            else if (tokens[0] == verb::LIST_REQUESTS) {
                if (tokens.size() != 2) reply = "Usage: list_requests <groupid>";
                else if (logged_in_userid.empty()) reply = "Error: You must be logged in to view requests.";
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1];
                    if (!group_exists_locked(groupid)) reply = "Error: Group does not exist";
                    else if (tracker.groups[groupid].owner != logged_in_userid) reply = "Error: Only owner can view requests";
                    else {
                        string body;
                        for (auto const& [uid, vp] : tracker.groups[groupid].requests) {
                            if (vp.present) body += uid + "\n";
                        }
                        reply = body.empty() ? "No pending requests" : ("Pending requests for " + groupid + ":\n" + body);
                    }
                }
            }
            else if (tokens[0] == verb::ACCEPT_REQUEST) {
                if (tokens.size() != 3) reply = "Usage: accept_request <groupid> <userid>";
                else if (logged_in_userid.empty()) reply = "Error: You must be logged in to accept requests.";
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1], userid_to_accept = tokens[2];
                    if (!group_exists_locked(groupid)) reply = "Error: Group does not exist";
                    else if (tracker.groups[groupid].owner != logged_in_userid) reply = "Error: Only owner can accept requests";
                    else {
                        auto &reqs = tracker.groups[groupid].requests;
                        auto rit = reqs.find(userid_to_accept);
                        bool has_req = rit != reqs.end() && rit->second.present;
                        if (!has_req) reply = "Error: No such request";
                        else {
                            uint64_t v1 = next_version_locked();
                            apply_and_persist_and_propagate_locked(
                                "REQUEST " + groupid + " " + userid_to_accept + " 0 " + to_string(v1) + " " + to_string(tracker.tracker_id));
                            uint64_t v2 = next_version_locked();
                            apply_and_persist_and_propagate_locked(
                                "MEMBER " + groupid + " " + userid_to_accept + " 1 " + to_string(v2) + " " + to_string(tracker.tracker_id));
                            reply = "Request accepted";
                        }
                    }
                }
            }
            else if (tokens[0] == verb::UPLOAD_FILE) {
                if (tokens.size() < 4) {
                    reply = "Usage: upload_file <groupid> <filename> <filesize> <filehash> <piecehashes...>";
                } else if (logged_in_userid.empty()) {
                    reply = "Error: You must be logged in to upload a file.";
                } else {
                    size_t filesize = 0;
                    bool parse_ok = true;
                    try {
                        filesize = stoull(tokens[3]);
                    } catch (const std::exception &) {
                        parse_ok = false;
                    }

                    if (!parse_ok) {
                        reply = "Error: Invalid file size";
                    } else {
                        lock_guard<mutex> lock(tracker.mtx);
                        string groupid = tokens[1];
                        string userid = logged_in_userid;
                        string filename = tokens[2];

                        string filehash;
                        vector<string> piece_hashes;
                        if (tokens.size() >= 5) {
                            filehash = tokens[4];
                            if (tokens.size() > 5) piece_hashes.assign(tokens.begin() + 5, tokens.end());
                        }

                        if (!group_exists_locked(groupid)) reply = "Error: Group does not exist";
                        else {
                            auto &members = tracker.groups[groupid].members;
                            auto mit = members.find(userid);
                            bool is_member = mit != members.end() && mit->second.present;
                            if (!is_member) reply = "Error: You are not a member of this group";
                            else {
                                string file_record = "FILE " + groupid + " " + filename + " " + to_string(filesize) + " " + filehash;
                                for (auto &h : piece_hashes) file_record += " " + h;
                                apply_and_persist_and_propagate_locked(file_record);

                                uint64_t v = next_version_locked();
                                apply_and_persist_and_propagate_locked(
                                    "SEEDER " + groupid + " " + filename + " " + userid + " 1 " + to_string(v) + " " + to_string(tracker.tracker_id));
                                reply = "File uploaded successfully";
                            }
                        }
                    }
                }
            }

            else if (tokens[0] == verb::LIST_FILES) {
                if (tokens.size() != 2) {
                    reply = "Usage: list_files <groupid>\n";
                } else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1];
                    if (!group_exists_locked(groupid)) {
                        reply = "Error: Group does not exist\n";
                    } else {
                        reply = "Files in group " + groupid + ":\n";
                        for (auto &kv : tracker.group_files[groupid]) {
                            FileInfo &f = kv.second;
                            reply += f.filename + " (" + to_string(f.filesize) + " bytes, hash=" + f.file_hash + ")\n";

                            reply += "  Seeders: ";
                            bool any = false;
                            for (auto &s : f.seeders) {
                                if (!s.second.present) continue;
                                reply += s.first + " ";
                                any = true;
                            }
                            reply += any ? "\n" : "None\n";
                        }
                    }
                }
            }

            else if (tokens[0] == verb::DOWNLOAD_FILE) {
                if (tokens.size() < 3) {
                    reply = "Usage: download_file <groupid> <filename>";
                } else if (logged_in_userid.empty()) {
                    reply = "Error: You must be logged in to download a file.";
                } else {
                    string groupid = tokens[1];
                    string filename = tokens[2];

                    lock_guard<mutex> lock(tracker.mtx);
                    if (!group_exists_locked(groupid)) {
                        reply = "Error: Group does not exist";
                    } else if (!tracker.group_files[groupid].count(filename)) {
                        reply = "Error: File does not exist in group";
                    } else {
                        FileInfo &f = tracker.group_files[groupid][filename];

                        reply = "FILEINFO " + filename + " " + to_string(f.filesize) + " " + f.file_hash;
                        for (auto &h : f.piece_hashes) reply += " " + h;
                        reply += "\n";

                        reply += "SEEDERS";
                        for (auto &s : f.seeders) {
                            if (!s.second.present) continue;
                            auto it_user = tracker.users.find(s.first);
                            auto it_addr = tracker.user_addr.find(s.first);
                            if (it_user != tracker.users.end() && it_user->second.logged_in &&
                                it_addr != tracker.user_addr.end()) {
                                auto [ip, port] = it_addr->second;
                                reply += " " + ip + ":" + to_string(port);
                            }
                        }
                    }
                }
            }

            else if (tokens[0] == verb::STOP_SHARE) {
                if (tokens.size() != 3) {
                    reply = "Usage: stop_share <groupid> <filename>";
                } else if (logged_in_userid.empty()) {
                    reply = "Error: You must be logged in to stop sharing a file.";
                } else {
                    string groupid = tokens[1];
                    string filename = tokens[2];

                    lock_guard<mutex> lock(tracker.mtx);
                    if (!group_exists_locked(groupid)) {
                        reply = "Error: Group does not exist";
                    } else if (!tracker.group_files[groupid].count(filename)) {
                        reply = "Error: File does not exist in this group";
                    } else {
                        auto &seeders = tracker.group_files[groupid][filename].seeders;
                        auto sit = seeders.find(logged_in_userid);
                        bool is_seeding = sit != seeders.end() && sit->second.present;
                        if (!is_seeding) {
                            reply = "You were not seeding this file";
                        } else {
                            uint64_t v = next_version_locked();
                            apply_and_persist_and_propagate_locked(
                                "SEEDER " + groupid + " " + filename + " " + logged_in_userid + " 0 " + to_string(v) + " " + to_string(tracker.tracker_id));
                            reply = "Stopped sharing file " + filename;
                        }
                    }
                }
            }

            else {
                // Note: there is deliberately no network "quit" command.
                // Shutting the tracker down is a local, trusted action typed
                // into its own console (see handle_console_input) - a
                // remote, unauthenticated peer must not be able to do it.
                reply = "Error: Unknown command '" + tokens[0] + "'\n";
            }

            if (!reply.empty()) {
                write(client_sock, reply.c_str(), reply.size());
            }
        }
    }

    if (!logged_in_userid.empty()) {
        lock_guard<mutex> lock(tracker.mtx);
        if (tracker.users.count(logged_in_userid)) {
            string passhash = tracker.users[logged_in_userid].password;
            uint64_t v = next_version_locked();
            apply_and_persist_and_propagate_locked(
                "USER " + logged_in_userid + " " + passhash + " 0 " + to_string(v) + " " + to_string(tracker.tracker_id));
            cout << "User '" << logged_in_userid << "' has disconnected and was logged out.\n";
        }
    }
    close(client_sock);
}

void handle_console_input() {
    string cmd;
    while (true) {
        cout << "tracker> ";
        if (!getline(cin, cmd)) break;
        if (cmd == "quit") {
            cout << "Shutting down tracker...\n";
            exit(0);
        } else {
            cout << "Unknown tracker command: " << cmd << "\n";
        }
    }
}

int main(int argc, char* argv[]) {
    if (argc < 3) {
        cerr << "Usage: ./tracker <tracker_info.txt> <tracker_no>\n";
        return 1;
    }

    int tracker_no;
    try {
        tracker_no = stoi(argv[2]);
    } catch (const std::exception &) {
        cerr << "Error: <tracker_no> must be an integer\n";
        return 1;
    }

    int fd = open(argv[1], O_RDONLY);
    if (fd < 0) {
        perror("open failed");
        return 1;
    }

    char file_buf[1024];
    memset(file_buf, 0, sizeof(file_buf));
    int bytes_read = read(fd, file_buf, sizeof(file_buf) - 1);
    if (bytes_read <= 0) {
        perror("read");
        close(fd);
        return 1;
    }
    close(fd);

    string file_content(file_buf);

    vector<string> lines;
    size_t pos = 0;
    while (pos < file_content.size()) {
        size_t e = file_content.find('\n', pos);
        if (e == string::npos) e = file_content.size();
        string line = file_content.substr(pos, e - pos);
        if (!line.empty()) lines.push_back(line);
        pos = e + 1;
    }

    if (tracker_no < 1 || tracker_no > (int)lines.size()) {
        cerr << "Error: Invalid tracker_no or tracker_info.txt\n";
        return 1;
    }

    string ip;
    int port;

    try {
        string line = lines[tracker_no - 1];
        size_t sp = line.find(' ');
        if (sp == string::npos) {
            cerr << "Error: Invalid tracker_info.txt format\n";
            return 1;
        }
        ip = line.substr(0, sp);
        port = stoi(line.substr(sp + 1));
    } catch (const std::exception &) {
        cerr << "Error: Invalid tracker_info.txt format\n";
        return 1;
    }

    int peer_index = (tracker_no == 1) ? 1 : 0;
    if (peer_index < 0 || peer_index >= (int)lines.size()) {
        cerr << "Error: No peer info found\n";
        return 1;
    }
    try {
        string line = lines[peer_index];
        size_t sp = line.find(' ');
        tracker.peer_ip = line.substr(0, sp);
        tracker.peer_port = stoi(line.substr(sp + 1));
    } catch (const std::exception &) {
        cerr << "Error: Invalid tracker_info.txt format for peer\n";
        return 1;
    }

    tracker.tracker_id = tracker_no;
    string data_dir = "data";
    string tracker_dir = data_dir + "/tracker" + to_string(tracker_no);
    ensure_dir(data_dir);
    ensure_dir(tracker_dir);
    tracker.snapshot_path = tracker_dir + "/state.snapshot";
    tracker.wal_path = tracker_dir + "/state.wal";
    load_persisted_state();

    int sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        perror("socket");
        return 1;
    }

    sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(port);
    inet_pton(AF_INET, ip.c_str(), &server_addr.sin_addr);
    int opt = 1;
    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        return 1;
    }

    if (bind(sockfd, (sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("bind");
        return 1;
    }

    if (listen(sockfd, 5) < 0) {
        perror("listen");
        return 1;
    }

    cout << "Tracker " << tracker_no
         << " running at " << ip << ":" << port << "\n";

    thread([](){
        sleep(1);
        sync_with_peer();
    }).detach();
    thread(snapshot_thread_fn).detach();
    thread(handle_console_input).detach();

    while (true) {
        int client_sock = accept(sockfd, nullptr, nullptr);
        if (client_sock < 0) {
            perror("accept");
            continue;
        }
        thread(handle_client, client_sock).detach();
    }

    close(sockfd);
    return 0;
}
