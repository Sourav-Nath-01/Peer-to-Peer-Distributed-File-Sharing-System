#include "tracker.h"
#include "../common/protocol.h"
#include "../common/crypto.h"
#include <iostream>
#include <thread>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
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

// Applies both a full-state snapshot (serialize_state()) and a single
// incremental event (one line, sent as "SYNC <line>" by propagate_to_peer)
// since both use the same per-record token format. Malformed lines are
// skipped rather than allowed to crash the tracker via an uncaught
// std::stoi/std::stoull exception - a peer sending a corrupt sync payload
// should not be able to take the whole coordination layer down.
//
// NOTE: this is a plain union merge with no version/timestamp comparison,
// so out-of-order or duplicate delivery is merge-safe but a delete that
// races an insert can still resurrect state. Real convergence (version
// vectors + tombstones) is tracked as future work; see project roadmap.
void apply_serialized_state(const string &data) {
    vector<string> lines = split_lines(data);
    lock_guard<mutex> lock(tracker.mtx);

    for (auto &line : lines) {
        vector<string> tokens = split(line);
        if (tokens.empty()) continue;

        try {
            if (tokens[0] == "USER" && tokens.size() >= 4) {
                string user = tokens[1];
                string passhash = tokens[2];
                bool logged = stoi(tokens[3]) != 0;
                tracker.users[user] = {passhash, logged};
            }
            else if (tokens[0] == "ADDR" && tokens.size() >= 4) {
                string user = tokens[1];
                string ip = tokens[2];
                int port = stoi(tokens[3]);
                tracker.user_addr[user] = {ip, port};
            }
            else if (tokens[0] == "GROUP" && tokens.size() >= 3) {
                string gid = tokens[1];
                string owner = tokens[2];
                tracker.groups[gid].owner = owner;
            }
            else if (tokens[0] == "MEMBER" && tokens.size() >= 3) {
                string gid = tokens[1];
                string user = tokens[2];
                tracker.groups[gid].members.insert(user);
            }
            else if (tokens[0] == "MEMBER_LEAVE" && tokens.size() >= 3) {
                string gid = tokens[1];
                string user = tokens[2];
                if (tracker.groups.count(gid)) {
                    tracker.groups[gid].members.erase(user);
                    if (tracker.groups[gid].owner == user) {
                        tracker.groups.erase(gid);
                    }
                }
            }
            else if (tokens[0] == "REQUEST" && tokens.size() >= 3) {
                string gid = tokens[1];
                string user = tokens[2];
                tracker.groups[gid].requests.insert(user);
            }
            else if (tokens[0] == "ACCEPT" && tokens.size() >= 3) {
                string gid = tokens[1];
                string user = tokens[2];
                if (tracker.groups.count(gid)) {
                    tracker.groups[gid].requests.erase(user);
                    tracker.groups[gid].members.insert(user);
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
            else if (tokens[0] == "SEEDER" && tokens.size() >= 4) {
                string gid = tokens[1], fname = tokens[2], uid = tokens[3];
                tracker.group_files[gid][fname].seeders.insert(uid);
            }
            else if (tokens[0] == "STOP_SHARE" && tokens.size() >= 4) {
                string gid = tokens[1], fname = tokens[2], uid = tokens[3];
                if (tracker.group_files.count(gid) && tracker.group_files[gid].count(fname)) {
                    tracker.group_files[gid][fname].seeders.erase(uid);
                }
            }
        } catch (const std::exception &e) {
            cerr << "[sync] Skipping malformed sync line: \"" << line << "\" (" << e.what() << ")\n";
            continue;
        }
    }
}

// Full-state pull, run on a timer against the peer tracker. Each iteration
// opens a fresh connection, asks for the peer's whole state, applies it,
// and closes - the peer closes its end right after replying (see the
// SYNC_FULL_REQUEST handler in handle_client), so this recv loop
// terminates on EOF instead of blocking forever.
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

// Fire-and-forget a single incremental event to the peer tracker: open a
// connection, send one "SYNC <record line>" message, close. The receiving
// tracker applies it via apply_serialized_state and its own read loop
// naturally unblocks once we close here.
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

string serialize_state() {
    lock_guard<mutex> lock(tracker.mtx);
    string data;

    for (auto &kv : tracker.users) {
        data += "USER " + kv.first + " " + kv.second.password + " " + (kv.second.logged_in ? "1" : "0") + "\n";
    }

    for (auto &kv : tracker.user_addr) {
        data += "ADDR " + kv.first + " " + kv.second.first + " " + to_string(kv.second.second) + "\n";
    }

    for (auto &kv : tracker.groups) {
        data += "GROUP " + kv.first + " " + kv.second.owner + "\n";
        for (auto &m : kv.second.members) {
            data += "MEMBER " + kv.first + " " + m + "\n";
        }
        for (auto &r : kv.second.requests) {
            data += "REQUEST " + kv.first + " " + r + "\n";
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
                data += "SEEDER " + gid + " " + f.filename + " " + s + "\n";
            }
        }
    }
    return data;
}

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
                        tracker.users[userid] = {password_hash, false};
                        reply = "User created successfully";
                        propagate_to_peer("SYNC USER " + userid + " " + password_hash + " 0");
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
                            tracker.users[userid].logged_in = true;
                            logged_in_userid = userid;
                            tracker.user_addr[userid] = {ip, port};
                            reply = "Login successful";
                            propagate_to_peer("SYNC USER " + userid + " " + tracker.users[userid].password + " 1");
                            propagate_to_peer("SYNC ADDR " + userid + " " + ip + " " + to_string(port));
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
                        tracker.users[logged_in_userid].logged_in = false;
                        propagate_to_peer("SYNC USER " + logged_in_userid + " " + tracker.users[logged_in_userid].password + " 0");
                    }

                    for (auto &group_pair : tracker.group_files) {
                        for (auto &file_pair : group_pair.second) {
                            if (file_pair.second.seeders.erase(logged_in_userid) > 0) {
                                propagate_to_peer("SYNC STOP_SHARE " + group_pair.first + " " + file_pair.first + " " + logged_in_userid);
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
                    if (tracker.groups.count(groupid)) reply = "Error: Group already exists";
                    else {
                        string owner = logged_in_userid;
                        Group g;
                        g.owner = owner;
                        g.members.insert(owner);
                        tracker.groups[groupid] = g;
                        reply = "Group created successfully";
                        propagate_to_peer("SYNC GROUP " + groupid + " " + owner);
                        propagate_to_peer("SYNC MEMBER " + groupid + " " + owner);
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

                    if (!tracker.groups.count(groupid)) {
                        reply = "Error: Group does not exist";
                    } else {
                        tracker.groups[groupid].requests.insert(userid_requesting);
                        reply = "Join request sent";
                        propagate_to_peer("SYNC REQUEST " + groupid + " " + userid_requesting);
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
                    if (!tracker.groups.count(groupid)) reply = "Error: Group does not exist";
                    else if (!tracker.groups[groupid].members.count(userid)) reply = "Error: User not in group";
                    else {
                        tracker.groups[groupid].members.erase(userid);
                        if (tracker.groups[groupid].owner == userid) {
                            tracker.groups.erase(groupid);
                            reply = "Owner left, group deleted";
                        } else {
                            reply = "Left group successfully";
                        }
                        propagate_to_peer("SYNC MEMBER_LEAVE " + groupid + " " + userid);
                    }
                }
            }
            else if (tokens[0] == verb::LIST_GROUPS) {
                lock_guard<mutex> lock(tracker.mtx);
                if (tracker.groups.empty()) {
                    reply = "No groups available\n";
                } else {
                    reply = "Groups:\n";
                    for (auto const& [groupid, group] : tracker.groups) {
                        reply += "- " + groupid + "\n";
                    }
                }
            }
            else if (tokens[0] == verb::LIST_REQUESTS) {
                if (tokens.size() != 2) reply = "Usage: list_requests <groupid>";
                else if (logged_in_userid.empty()) reply = "Error: You must be logged in to view requests.";
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1];
                    if (!tracker.groups.count(groupid)) reply = "Error: Group does not exist";
                    else if (tracker.groups[groupid].owner != logged_in_userid) reply = "Error: Only owner can view requests";
                    else if (tracker.groups[groupid].requests.empty()) reply = "No pending requests";
                    else {
                        reply = "Pending requests for " + groupid + ":\n";
                        for (auto const& req : tracker.groups[groupid].requests) {
                            reply += req + "\n";
                        }
                    }
                }
            }
            else if (tokens[0] == verb::ACCEPT_REQUEST) {
                if (tokens.size() != 3) reply = "Usage: accept_request <groupid> <userid>";
                else if (logged_in_userid.empty()) reply = "Error: You must be logged in to accept requests.";
                else {
                    lock_guard<mutex> lock(tracker.mtx);
                    string groupid = tokens[1], userid_to_accept = tokens[2];
                    if (!tracker.groups.count(groupid)) reply = "Error: Group does not exist";
                    else if (tracker.groups[groupid].owner != logged_in_userid) reply = "Error: Only owner can accept requests";
                    else if (!tracker.groups[groupid].requests.count(userid_to_accept)) reply = "Error: No such request";
                    else {
                        tracker.groups[groupid].requests.erase(userid_to_accept);
                        tracker.groups[groupid].members.insert(userid_to_accept);
                        reply = "Request accepted";
                        propagate_to_peer("SYNC ACCEPT " + groupid + " " + userid_to_accept);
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

                        if (!tracker.groups.count(groupid)) reply = "Error: Group does not exist";
                        else if (!tracker.groups[groupid].members.count(userid)) reply = "Error: You are not a member of this group";
                        else {
                            FileInfo &f = tracker.group_files[groupid][filename];
                            f.filename = filename;
                            f.filesize = filesize;
                            f.file_hash = filehash;
                            f.piece_hashes = piece_hashes;
                            f.seeders.insert(userid);
                            reply = "File uploaded successfully";

                            string sync_file_line = "SYNC FILE " + groupid + " " + filename + " " + to_string(filesize) + " " + filehash;
                            for (auto &h : piece_hashes) sync_file_line += " " + h;
                            propagate_to_peer(sync_file_line);
                            propagate_to_peer("SYNC SEEDER " + groupid + " " + filename + " " + userid);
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
                    if (!tracker.groups.count(groupid)) {
                        reply = "Error: Group does not exist\n";
                    } else {
                        reply = "Files in group " + groupid + ":\n";
                        for (auto &kv : tracker.group_files[groupid]) {
                            FileInfo &f = kv.second;
                            reply += f.filename + " (" + to_string(f.filesize) + " bytes, hash=" + f.file_hash + ")\n";

                            reply += "  Seeders: ";
                            if (f.seeders.empty()) reply += "None\n";
                            else {
                                for (auto &s : f.seeders) reply += s + " ";
                                reply += "\n";
                            }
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
                    if (!tracker.groups.count(groupid)) {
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
                            auto it_user = tracker.users.find(s);
                            auto it_addr = tracker.user_addr.find(s);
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
                    if (!tracker.groups.count(groupid)) {
                        reply = "Error: Group does not exist";
                    } else if (!tracker.group_files[groupid].count(filename)) {
                        reply = "Error: File does not exist in this group";
                    } else {
                        FileInfo &f = tracker.group_files[groupid][filename];
                        if (f.seeders.erase(logged_in_userid)) {
                            reply = "Stopped sharing file " + filename;
                            propagate_to_peer("SYNC STOP_SHARE " + groupid + " " + filename + " " + logged_in_userid);
                        } else {
                            reply = "You were not seeding this file";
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
            tracker.users[logged_in_userid].logged_in = false;
            cout << "User '" << logged_in_userid << "' has disconnected and was logged out.\n";
            propagate_to_peer("SYNC USER " + logged_in_userid + " " + tracker.users[logged_in_userid].password + " 0");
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
