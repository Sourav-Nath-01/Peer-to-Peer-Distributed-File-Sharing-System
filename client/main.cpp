#include "client.h"
#include "../common/protocol.h"

#include <sys/stat.h>

#include <fstream>
#include <iostream>

// ---------------------------------------------------------------------------
// Client command loop.
//
// Most commands are a thin pass-through: send the line to the tracker, print
// whatever comes back. Only upload_file, download_file and show_downloads
// need real work on this side, because those involve local files or the
// background download threads.
// ---------------------------------------------------------------------------

// Session state owned by the command loop (single threaded, so no lock).
static std::string g_current_user;
static std::string g_listen_address;

// Prints an OK/ERR reply from the tracker in a consistent way.
static void print_reply(const std::string &status,
                        const std::vector<std::string> &body) {
    if (status != proto::STATUS_OK) {
        std::cout << "Error: " << (body.empty() ? "request failed" : body[0]) << "\n";
        return;
    }
    if (body.empty()) {
        std::cout << "(nothing to show)\n";
        return;
    }
    for (const auto &line : body) std::cout << line << "\n";
}

// Sends a command straight to the tracker and prints the reply.
static void forward_to_tracker(const std::string &command) {
    std::string status;
    std::vector<std::string> body;
    if (!g_tracker.request(command, status, body)) {
        std::cout << "Error: could not reach any tracker\n";
        return;
    }
    print_reply(status, body);
}

// Strips directories from a path: "/home/me/song.mp3" -> "song.mp3".
// The file is shared under its base name so peers can request it by name.
static std::string base_name(const std::string &path) {
    size_t slash = path.find_last_of('/');
    return (slash == std::string::npos) ? path : path.substr(slash + 1);
}

// upload_file <group_id> <file_path>
//
// Hashing happens here rather than on the tracker: the tracker never sees
// file contents, only metadata, which is what keeps the system peer to peer.
static void cmd_upload_file(const std::vector<std::string> &args) {
    if (args.size() != 3) {
        std::cout << "Usage: upload_file <group_id> <file_path>\n";
        return;
    }
    if (g_current_user.empty()) {
        std::cout << "Error: not logged in\n";
        return;
    }

    const std::string &group_id = args[1];
    const std::string &path = args[2];

    struct stat info {};
    if (stat(path.c_str(), &info) != 0 || !S_ISREG(info.st_mode)) {
        std::cout << "Error: no such file: " << path << "\n";
        return;
    }
    if (info.st_size == 0) {
        std::cout << "Error: cannot share an empty file\n";
        return;
    }

    std::cout << "Hashing " << path << " ...\n";
    size_t filesize = 0;
    std::string file_hash;
    std::vector<std::string> piece_hashes;
    if (!hash_file(path, filesize, file_hash, piece_hashes)) {
        std::cout << "Error: could not read " << path << "\n";
        return;
    }

    const std::string filename = base_name(path);

    std::string request = "upload_file " + group_id + " " + filename + " " +
                          std::to_string(filesize) + " " + file_hash;
    for (const auto &hash : piece_hashes) request += " " + hash;

    std::string status;
    std::vector<std::string> body;
    if (!g_tracker.request(request, status, body)) {
        std::cout << "Error: could not reach any tracker\n";
        return;
    }

    // Only start serving the file once the tracker has accepted it.
    if (status == proto::STATUS_OK) {
        g_shared_files.add(group_id, filename, path);
    }
    print_reply(status, body);
}

// download_file <group_id> <file_name> <destination_path>
//
// Asks the tracker for the file's metadata and seeder list, then hands the
// work to a background thread so the prompt comes straight back and several
// downloads can run at once.
static void cmd_download_file(const std::vector<std::string> &args) {
    if (args.size() != 4) {
        std::cout << "Usage: download_file <group_id> <file_name> <destination_path>\n";
        return;
    }
    if (g_current_user.empty()) {
        std::cout << "Error: not logged in\n";
        return;
    }

    const std::string &group_id = args[1];
    const std::string &filename = args[2];
    const std::string &dest_path = args[3];

    std::string status;
    std::vector<std::string> body;
    if (!g_tracker.request("download_file " + group_id + " " + filename, status, body)) {
        std::cout << "Error: could not reach any tracker\n";
        return;
    }
    if (status != proto::STATUS_OK) {
        print_reply(status, body);
        return;
    }
    if (body.size() != 3) {
        std::cout << "Error: malformed reply from tracker\n";
        return;
    }

    // Line 1: "<filesize> <file_hash>"   Line 2: seeders   Line 3: piece hashes
    std::vector<std::string> meta = proto::split(body[0]);
    std::vector<std::string> peers = proto::split(body[1]);
    std::vector<std::string> piece_hashes = proto::split(body[2]);

    size_t filesize = 0;
    if (meta.size() != 2 || !proto::parse_size(meta[0], filesize)) {
        std::cout << "Error: malformed file metadata from tracker\n";
        return;
    }
    if (peers.empty()) {
        std::cout << "Error: no seeders are online for this file\n";
        return;
    }
    if (piece_hashes.empty()) {
        std::cout << "Error: tracker has no piece hashes for this file\n";
        return;
    }

    std::cout << "Downloading " << filename << " (" << filesize << " bytes, "
              << piece_hashes.size() << " pieces) from " << peers.size()
              << " peer(s) in the background.\n";

    start_download(group_id, filename, dest_path, filesize, meta[1], piece_hashes,
                   peers);
}

// show_downloads
//
// The spec asks for "[C] [group_id] filename" for a completed download; the
// same shape with [D] is used for one still in progress and [F] for a
// failed one.
static void cmd_show_downloads() {
    std::lock_guard<std::mutex> lock(g_downloads_mutex);

    if (g_downloads.empty()) {
        std::cout << "No downloads yet.\n";
        return;
    }

    for (const auto &download : g_downloads) {
        char state = 'D';
        if (download->finished) state = 'C';
        else if (download->failed) state = 'F';

        std::cout << "[" << state << "] [" << download->group_id << "] "
                  << download->filename;

        // Progress is extra information for a download still running; a
        // completed line stays exactly in the format the spec asks for.
        if (state == 'D') {
            std::cout << "  (" << download->completed_pieces.load() << "/"
                      << download->total_pieces << " pieces)";
        }
        std::cout << "\n";
    }
}

// stop_share <group_id> <file_name>
static void cmd_stop_share(const std::vector<std::string> &args) {
    if (args.size() != 3) {
        std::cout << "Usage: stop_share <group_id> <file_name>\n";
        return;
    }

    std::string status;
    std::vector<std::string> body;
    if (!g_tracker.request(proto::join(args), status, body)) {
        std::cout << "Error: could not reach any tracker\n";
        return;
    }

    // Stop serving locally as well, so a peer that still has our address
    // cannot keep pulling pieces of a file we withdrew.
    if (status == proto::STATUS_OK) {
        g_shared_files.remove(args[1], args[2]);
    }
    print_reply(status, body);
}

static void cmd_login(const std::vector<std::string> &args) {
    if (args.size() != 3) {
        std::cout << "Usage: login <user_id> <password>\n";
        return;
    }
    if (!g_current_user.empty()) {
        std::cout << "Error: already logged in as " << g_current_user << "\n";
        return;
    }

    // The listening address is appended so the tracker can tell other peers
    // where to reach this client.
    std::string status;
    std::vector<std::string> body;
    std::string request = "login " + args[1] + " " + args[2] + " " + g_listen_address;
    if (!g_tracker.request(request, status, body)) {
        std::cout << "Error: could not reach any tracker\n";
        return;
    }

    if (status == proto::STATUS_OK) {
        g_current_user = args[1];
        // Remembered so the session can be restored if we fail over.
        g_tracker.set_credentials(args[1], args[2], g_listen_address);
    }
    print_reply(status, body);
}

static void cmd_logout() {
    std::string status;
    std::vector<std::string> body;
    if (!g_tracker.request("logout", status, body)) {
        std::cout << "Error: could not reach any tracker\n";
        return;
    }

    if (status == proto::STATUS_OK) {
        g_current_user.clear();
        g_tracker.clear_credentials();
    }
    print_reply(status, body);
}

// Reads "<ip> <port>" per line from the tracker info file.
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
    return !out.empty();
}

static void print_help() {
    std::cout <<
        "Commands:\n"
        "  create_user <user_id> <password>\n"
        "  login <user_id> <password>\n"
        "  logout\n"
        "  create_group <group_id>\n"
        "  join_group <group_id>\n"
        "  leave_group <group_id>\n"
        "  list_groups\n"
        "  list_requests <group_id>\n"
        "  accept_request <group_id> <user_id>\n"
        "  upload_file <group_id> <file_path>\n"
        "  list_files <group_id>\n"
        "  download_file <group_id> <file_name> <destination_path>\n"
        "  show_downloads\n"
        "  stop_share <group_id> <file_name>\n"
        "  help | exit\n";
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        std::cerr << "Usage: " << argv[0] << " <IP>:<PORT> <tracker_info.txt>\n";
        return 1;
    }

    // This client's own listening address, where peers fetch pieces from us.
    std::string listen_ip;
    int listen_port = 0;
    if (!proto::parse_address(argv[1], listen_ip, listen_port)) {
        std::cerr << "Error: first argument must be <IP>:<PORT>\n";
        return 1;
    }
    g_listen_address = argv[1];

    std::vector<std::pair<std::string, int>> trackers;
    if (!load_tracker_info(argv[2], trackers)) {
        std::cerr << "Error: could not read tracker addresses from " << argv[2] << "\n";
        return 1;
    }

    if (!start_piece_server(listen_ip, listen_port)) {
        std::cerr << "Error: could not listen on " << argv[1] << "\n";
        return 1;
    }
    std::cout << "Sharing pieces on " << argv[1] << "\n";

    if (!g_tracker.connect_any(trackers)) {
        std::cerr << "Error: no tracker is reachable\n";
        return 1;
    }

    print_help();

    std::string line;
    while (true) {
        std::cout << "> " << std::flush;
        if (!std::getline(std::cin, line)) break;

        std::vector<std::string> args = proto::split(line);
        if (args.empty()) continue;

        const std::string &command = args[0];

        if (command == "exit" || command == "quit") {
            break;
        } else if (command == "help") {
            print_help();
        } else if (command == "login") {
            cmd_login(args);
        } else if (command == "logout") {
            cmd_logout();
        } else if (command == "upload_file") {
            cmd_upload_file(args);
        } else if (command == "download_file") {
            cmd_download_file(args);
        } else if (command == "show_downloads") {
            cmd_show_downloads();
        } else if (command == "stop_share") {
            cmd_stop_share(args);
        } else if (command == "create_user" || command == "create_group" ||
                   command == "join_group" || command == "leave_group" ||
                   command == "list_groups" || command == "list_requests" ||
                   command == "accept_request" || command == "list_files") {
            // These need no local work, so the line goes straight through.
            forward_to_tracker(line);
        } else {
            std::cout << "Unknown command: " << command << " (type 'help')\n";
        }
    }

    g_tracker.close_connection();
    std::cout << "Client exiting\n";
    return 0;
}
