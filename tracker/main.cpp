#include "tracker.h"
#include "../common/protocol.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>
#include <fstream>
#include <iostream>
#include <thread>

// ---------------------------------------------------------------------------
// Tracker server.
//
// Threading model: one detached thread per client connection, plus one
// thread for the periodic peer exchange and one for the local console.
// Thread-per-connection is used because the number of clients is small and
// a blocking read per connection keeps each handler simple to follow. All
// handlers share g_state and take its mutex around any access.
// ---------------------------------------------------------------------------

// Per-connection session data. Login state belongs to a connection, not to
// the tracker as a whole, so it lives here rather than in TrackerState.
struct Session {
    std::string user_id; // empty until the client logs in
};

// --- Command handlers ------------------------------------------------------
//
// Each handler receives the already-split request and returns the reply.
// A handler either sends OK with a body, or ERR with a reason.

static bool handle_create_user(int sock, const std::vector<std::string> &args) {
    if (args.size() != 3) return proto::send_err(sock, "Usage: create_user <user_id> <password>");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &user_id = args[1];

    if (g_state.users.count(user_id)) return proto::send_err(sock, "User already exists");

    apply_and_push("USER " + user_id + " " + args[2] + " 0 - 0 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    return proto::send_ok(sock, "User created successfully");
}

static bool handle_login(int sock, const std::vector<std::string> &args, Session &session) {
    // The client appends its own listening address so peers can reach it.
    if (args.size() != 4) return proto::send_err(sock, "Usage: login <user_id> <password>");
    if (!session.user_id.empty()) return proto::send_err(sock, "Already logged in");

    std::string ip;
    int port = 0;
    if (!proto::parse_address(args[3], ip, port)) {
        return proto::send_err(sock, "Invalid client address");
    }

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &user_id = args[1];

    auto it = g_state.users.find(user_id);
    if (it == g_state.users.end()) return proto::send_err(sock, "No such user");
    if (it->second.password != args[2]) return proto::send_err(sock, "Incorrect password");

    session.user_id = user_id;
    apply_and_push("USER " + user_id + " " + it->second.password + " 1 " + ip +
                   " " + std::to_string(port) + " " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    return proto::send_ok(sock, "Login successful");
}

// Marks the user offline and stops sharing all of their files, as required
// by the spec ("logout - End current session and stop sharing files").
// Also called when a connection drops without a clean logout.
static void logout_user(const std::string &user_id) {
    std::lock_guard<std::mutex> lock(g_state.mutex);

    auto it = g_state.users.find(user_id);
    if (it == g_state.users.end()) return;

    apply_and_push("USER " + user_id + " " + it->second.password + " 0 - 0 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));

    for (auto &group : g_state.group_files) {
        for (auto &file : group.second) {
            auto seeder = file.second.seeders.find(user_id);
            if (seeder != file.second.seeders.end() && seeder->second.present) {
                apply_and_push("SEEDER " + group.first + " " + file.first + " " +
                               user_id + " 0 " + std::to_string(next_version()) +
                               " " + std::to_string(g_state.tracker_id));
            }
        }
    }
}

static bool handle_create_group(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 2) return proto::send_err(sock, "Usage: create_group <group_id>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];

    if (group_exists(group_id)) return proto::send_err(sock, "Group already exists");

    apply_and_push("GROUP " + group_id + " " + session.user_id + " 0 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    // The owner is automatically a member.
    apply_and_push("MEMBER " + group_id + " " + session.user_id + " 1 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    return proto::send_ok(sock, "Group created successfully");
}

static bool handle_join_group(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 2) return proto::send_err(sock, "Usage: join_group <group_id>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];

    if (!group_exists(group_id)) return proto::send_err(sock, "No such group");
    if (is_member(group_id, session.user_id)) return proto::send_err(sock, "Already a member");

    apply_and_push("REQUEST " + group_id + " " + session.user_id + " 1 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    return proto::send_ok(sock, "Join request sent");
}

static bool handle_leave_group(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 2) return proto::send_err(sock, "Usage: leave_group <group_id>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];

    if (!group_exists(group_id)) return proto::send_err(sock, "No such group");
    if (!is_member(group_id, session.user_id)) return proto::send_err(sock, "Not a member of this group");

    // Removal is a tombstone, not an erase, so the other tracker learns
    // about it during the next full exchange.
    apply_and_push("MEMBER " + group_id + " " + session.user_id + " 0 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));

    // If the owner leaves, the group itself goes away.
    if (g_state.groups[group_id].owner == session.user_id) {
        apply_and_push("GROUP " + group_id + " " + session.user_id + " 1 " +
                       std::to_string(next_version()) + " " +
                       std::to_string(g_state.tracker_id));
        return proto::send_ok(sock, "Owner left; group deleted");
    }
    return proto::send_ok(sock, "Left group successfully");
}

static bool handle_list_groups(int sock) {
    std::lock_guard<std::mutex> lock(g_state.mutex);

    std::vector<std::string> body;
    for (const auto &entry : g_state.groups) {
        if (!entry.second.deleted) body.push_back(entry.first);
    }
    return proto::send_response(sock, proto::STATUS_OK, body);
}

static bool handle_list_requests(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 2) return proto::send_err(sock, "Usage: list_requests <group_id>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];

    if (!group_exists(group_id)) return proto::send_err(sock, "No such group");
    if (g_state.groups[group_id].owner != session.user_id) {
        return proto::send_err(sock, "Only the group owner can view requests");
    }

    std::vector<std::string> body;
    for (const auto &request : g_state.groups[group_id].requests) {
        if (request.second.present) body.push_back(request.first);
    }
    return proto::send_response(sock, proto::STATUS_OK, body);
}

static bool handle_accept_request(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 3) return proto::send_err(sock, "Usage: accept_request <group_id> <user_id>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];
    const std::string &new_member = args[2];

    if (!group_exists(group_id)) return proto::send_err(sock, "No such group");
    if (g_state.groups[group_id].owner != session.user_id) {
        return proto::send_err(sock, "Only the group owner can accept requests");
    }

    auto &requests = g_state.groups[group_id].requests;
    auto request = requests.find(new_member);
    if (request == requests.end() || !request->second.present) {
        return proto::send_err(sock, "No pending request from that user");
    }

    // Clear the request and add the membership.
    apply_and_push("REQUEST " + group_id + " " + new_member + " 0 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    apply_and_push("MEMBER " + group_id + " " + new_member + " 1 " +
                   std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    return proto::send_ok(sock, "Request accepted");
}

// upload_file <group> <name> <size> <file_hash> <piece_hash>...
// The client does the hashing; the tracker only stores the metadata and
// records the uploader as the first seeder.
static bool handle_upload_file(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() < 5) return proto::send_err(sock, "Malformed upload request");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    size_t filesize = 0;
    if (!proto::parse_size(args[3], filesize)) return proto::send_err(sock, "Invalid file size");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];
    const std::string &filename = args[2];

    if (!group_exists(group_id)) return proto::send_err(sock, "No such group");
    if (!is_member(group_id, session.user_id)) {
        return proto::send_err(sock, "You are not a member of this group");
    }

    std::string file_record = "FILE " + group_id + " " + filename + " " +
                              args[3] + " " + args[4];
    for (size_t i = 5; i < args.size(); ++i) file_record += " " + args[i];
    apply_and_push(file_record);

    apply_and_push("SEEDER " + group_id + " " + filename + " " + session.user_id +
                   " 1 " + std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    return proto::send_ok(sock, "File uploaded successfully");
}

static bool handle_list_files(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 2) return proto::send_err(sock, "Usage: list_files <group_id>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];

    if (!group_exists(group_id)) return proto::send_err(sock, "No such group");

    std::vector<std::string> body;
    auto group = g_state.group_files.find(group_id);
    if (group != g_state.group_files.end()) {
        for (const auto &entry : group->second) {
            body.push_back(entry.first + " " + std::to_string(entry.second.filesize));
        }
    }
    return proto::send_response(sock, proto::STATUS_OK, body);
}

// download_file <group> <name>
// Replies with three lines: file metadata, seeder addresses, piece hashes.
static bool handle_download_file(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 3) return proto::send_err(sock, "Usage: download_file <group_id> <file_name> <path>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];
    const std::string &filename = args[2];

    if (!group_exists(group_id)) return proto::send_err(sock, "No such group");
    if (!is_member(group_id, session.user_id)) {
        return proto::send_err(sock, "You are not a member of this group");
    }

    auto group = g_state.group_files.find(group_id);
    if (group == g_state.group_files.end() || !group->second.count(filename)) {
        return proto::send_err(sock, "No such file in this group");
    }
    const FileInfo &file = group->second.at(filename);

    // Only offer seeders that are currently online, and never point a client
    // at itself.
    std::vector<std::string> peers;
    for (const auto &seeder : file.seeders) {
        if (!seeder.second.present) continue;
        if (seeder.first == session.user_id) continue;

        auto user = g_state.users.find(seeder.first);
        if (user == g_state.users.end() || !user->second.logged_in) continue;
        peers.push_back(user->second.ip + ":" + std::to_string(user->second.port));
    }
    if (peers.empty()) return proto::send_err(sock, "No seeders online for this file");

    std::vector<std::string> body;
    body.push_back(std::to_string(file.filesize) + " " + file.file_hash);
    body.push_back(proto::join(peers));
    body.push_back(proto::join(file.piece_hashes));
    return proto::send_response(sock, proto::STATUS_OK, body);
}

static bool handle_stop_share(int sock, const std::vector<std::string> &args, Session &session) {
    if (args.size() != 3) return proto::send_err(sock, "Usage: stop_share <group_id> <file_name>");
    if (session.user_id.empty()) return proto::send_err(sock, "Not logged in");

    std::lock_guard<std::mutex> lock(g_state.mutex);
    const std::string &group_id = args[1];
    const std::string &filename = args[2];

    auto group = g_state.group_files.find(group_id);
    if (group == g_state.group_files.end() || !group->second.count(filename)) {
        return proto::send_err(sock, "No such file in this group");
    }

    auto &seeders = group->second[filename].seeders;
    auto seeder = seeders.find(session.user_id);
    if (seeder == seeders.end() || !seeder->second.present) {
        return proto::send_err(sock, "You are not sharing this file");
    }

    apply_and_push("SEEDER " + group_id + " " + filename + " " + session.user_id +
                   " 0 " + std::to_string(next_version()) + " " +
                   std::to_string(g_state.tracker_id));
    return proto::send_ok(sock, "Stopped sharing " + filename);
}

// --- Connection handling ---------------------------------------------------

// Serves one connection until the peer disconnects.
// Handles both client commands and messages from the other tracker.
static void handle_connection(int sock) {
    proto::LineReader reader(sock);
    Session session;
    std::string line;

    while (reader.read_line(line)) {
        std::vector<std::string> args = proto::split(line);
        if (args.empty()) continue;

        const std::string &command = args[0];

        // --- tracker-to-tracker messages ---
        if (command == "SYNC") {
            // "SYNC <record>" - apply one record from the peer tracker.
            if (line.size() > 5) {
                std::lock_guard<std::mutex> lock(g_state.mutex);
                apply_record(line.substr(5));
            }
            continue; // the peer does not wait for a reply
        }
        if (command == "SYNC_ALL") {
            std::vector<std::string> records;
            {
                std::lock_guard<std::mutex> lock(g_state.mutex);
                records = serialize_state();
            }
            proto::send_response(sock, proto::STATUS_OK, records);
            continue;
        }

        // --- client commands ---
        bool ok = true;
        if (command == "create_user") {
            ok = handle_create_user(sock, args);
        } else if (command == "login") {
            ok = handle_login(sock, args, session);
        } else if (command == "logout") {
            if (session.user_id.empty()) {
                ok = proto::send_err(sock, "Not logged in");
            } else {
                logout_user(session.user_id);
                session.user_id.clear();
                ok = proto::send_ok(sock, "Logout successful");
            }
        } else if (command == "create_group") {
            ok = handle_create_group(sock, args, session);
        } else if (command == "join_group") {
            ok = handle_join_group(sock, args, session);
        } else if (command == "leave_group") {
            ok = handle_leave_group(sock, args, session);
        } else if (command == "list_groups") {
            ok = handle_list_groups(sock);
        } else if (command == "list_requests") {
            ok = handle_list_requests(sock, args, session);
        } else if (command == "accept_request") {
            ok = handle_accept_request(sock, args, session);
        } else if (command == "upload_file") {
            ok = handle_upload_file(sock, args, session);
        } else if (command == "list_files") {
            ok = handle_list_files(sock, args, session);
        } else if (command == "download_file") {
            ok = handle_download_file(sock, args, session);
        } else if (command == "stop_share") {
            ok = handle_stop_share(sock, args, session);
        } else {
            // Note: there is deliberately no network "quit". The spec makes
            // quit a tracker console command, so accepting it here would let
            // any client shut the tracker down.
            ok = proto::send_err(sock, "Unknown command: " + command);
        }

        if (!ok) break; // the connection died while replying
    }

    // The connection is gone. If the user never sent logout, do it for them
    // so they are not left listed as an online seeder.
    if (!session.user_id.empty()) {
        std::cout << "Client '" << session.user_id << "' disconnected\n";
        logout_user(session.user_id);
    }
    close(sock);
}

// Reads "<ip> <port>" from each line of the tracker info file.
static bool load_tracker_info(const std::string &path,
                              std::vector<std::pair<std::string, int>> &out) {
    std::ifstream file(path);
    if (!file) return false;

    std::string line;
    while (std::getline(file, line)) {
        std::vector<std::string> parts = proto::split(line);
        if (parts.size() != 2) continue;

        int port = 0;
        if (!proto::parse_int(parts[1], port)) continue;
        out.push_back({parts[0], port});
    }
    return out.size() >= 2;
}

// Reads commands typed directly into the tracker's own terminal.
static void run_console() {
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line == "quit") {
            std::cout << "Tracker shutting down\n";
            std::exit(0);
        }
        if (!line.empty()) std::cout << "Unknown console command: " << line << "\n";
    }
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        std::cerr << "Usage: " << argv[0] << " <tracker_info.txt> <tracker_no>\n";
        return 1;
    }

    int tracker_no = 0;
    if (!proto::parse_int(argv[2], tracker_no) || tracker_no < 1 || tracker_no > 2) {
        std::cerr << "Error: tracker_no must be 1 or 2\n";
        return 1;
    }

    std::vector<std::pair<std::string, int>> trackers;
    if (!load_tracker_info(argv[1], trackers)) {
        std::cerr << "Error: could not read two tracker addresses from " << argv[1] << "\n";
        return 1;
    }

    const auto &self = trackers[tracker_no - 1];
    const auto &peer = trackers[tracker_no == 1 ? 1 : 0];

    g_state.tracker_id = tracker_no;
    g_state.peer_ip = peer.first;
    g_state.peer_port = peer.second;

    int listener = socket(AF_INET, SOCK_STREAM, 0);
    if (listener < 0) {
        perror("socket");
        return 1;
    }

    // Allows an immediate restart on the same port instead of waiting for
    // the kernel's TIME_WAIT period to expire.
    int reuse = 1;
    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(self.second);
    if (inet_pton(AF_INET, self.first.c_str(), &addr.sin_addr) <= 0) {
        std::cerr << "Error: invalid tracker address " << self.first << "\n";
        close(listener);
        return 1;
    }

    if (bind(listener, (sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(listener);
        return 1;
    }
    if (listen(listener, 16) < 0) {
        perror("listen");
        close(listener);
        return 1;
    }

    std::cout << "Tracker " << tracker_no << " listening on " << self.first << ":"
              << self.second << "\n";
    std::cout << "Peer tracker at " << peer.first << ":" << peer.second << "\n";
    std::cout << "Type 'quit' to shut down.\n";

    std::thread(run_sync_loop).detach();
    std::thread(run_console).detach();

    while (true) {
        int client = accept(listener, nullptr, nullptr);
        if (client < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }
        std::thread(handle_connection, client).detach();
    }

    close(listener);
    return 0;
}
