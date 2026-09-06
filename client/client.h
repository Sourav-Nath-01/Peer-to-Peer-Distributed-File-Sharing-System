#ifndef CLIENT_H
#define CLIENT_H

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Client-side structures.
//
// A client plays two roles at once:
//   - leecher: downloads files, fetching pieces from several peers in
//     parallel (see download.cpp),
//   - seeder:  serves pieces of files it owns to other clients
//     (see peer.cpp).
//
// Both roles run on background threads while the user keeps typing
// commands, so every structure shared between them is guarded by a mutex
// or is atomic.
// ---------------------------------------------------------------------------

// --- Files this client can serve to peers ----------------------------------

// Maps a shared file to its location on this machine. A file is registered
// here when the user uploads it, and again when a download of it finishes,
// which is what makes a downloader automatically become a seeder.
class SharedFiles {
public:
    void add(const std::string &group_id, const std::string &filename,
             const std::string &path);
    void remove(const std::string &group_id, const std::string &filename);

    // Looks up the local path for a shared file.
    // Returns false if this client is not sharing it.
    bool find(const std::string &group_id, const std::string &filename,
              std::string &path_out) const;

private:
    static std::string key(const std::string &group_id, const std::string &filename) {
        return group_id + "/" + filename;
    }

    mutable std::mutex mutex_;
    std::map<std::string, std::string> paths_;
};

extern SharedFiles g_shared_files;

// --- Download tracking -----------------------------------------------------

// One in-progress or finished download. Shared between the REPL thread
// (which prints progress) and the worker threads (which update it), so the
// mutable counters are atomic.
struct Download {
    std::string group_id;
    std::string filename;
    std::string dest_path;

    int total_pieces = 0;
    std::atomic<int> completed_pieces{0};
    std::atomic<bool> finished{false};
    std::atomic<bool> failed{false};
};

// The list of downloads started this session.
extern std::vector<std::shared_ptr<Download>> g_downloads;
extern std::mutex g_downloads_mutex;

// --- Connection to the tracker ---------------------------------------------

// A single connection to whichever tracker is reachable.
//
// Requests are serialized with a mutex because background download threads
// also talk to the tracker (to register as a seeder when they finish) while
// the user may be typing another command. Without the lock, two threads
// could interleave their requests and read each other's replies.
class TrackerConn {
public:
    // Connects to the first tracker in the list that answers.
    bool connect_any(const std::vector<std::pair<std::string, int>> &trackers);

    // Remembers the login so the session can be restored automatically if
    // we have to fail over to the other tracker mid-session.
    void set_credentials(const std::string &user_id, const std::string &password,
                         const std::string &listen_address);
    void clear_credentials();

    // Sends one command and reads the reply. If the connection has dropped,
    // reconnects to any available tracker, replays the login, and retries
    // once. Returns false only if no tracker could be reached.
    bool request(const std::string &command, std::string &status,
                 std::vector<std::string> &body);

    void close_connection();

private:
    bool send_and_receive(const std::string &command, std::string &status,
                          std::vector<std::string> &body);
    bool reconnect();

    std::mutex mutex_;
    int fd_ = -1;
    std::vector<std::pair<std::string, int>> trackers_;

    std::string user_id_;
    std::string password_;
    std::string listen_address_;
};

extern TrackerConn g_tracker;

// --- Peer role (peer.cpp) --------------------------------------------------

// Starts the background server that answers GET_PIECE requests from other
// clients. Returns false if the address could not be bound.
bool start_piece_server(const std::string &ip, int port);

// Downloads one piece from a peer ("ip:port") into out.
// Returns an empty string on success, or a human-readable reason on failure.
std::string fetch_piece_from_peer(const std::string &peer_address,
                                  const std::string &group_id,
                                  const std::string &filename, int piece_index,
                                  std::vector<char> &out);

// --- Download role (download.cpp) ------------------------------------------

// Starts a download on a background thread so the prompt stays usable and
// several files can download at the same time.
void start_download(const std::string &group_id, const std::string &filename,
                    const std::string &dest_path, size_t filesize,
                    const std::string &file_hash,
                    const std::vector<std::string> &piece_hashes,
                    const std::vector<std::string> &peers);

// --- File helpers (download.cpp) -------------------------------------------

// Computes the SHA1 of every 512 KB piece plus the whole file, reading the
// file one piece at a time so memory use stays flat for large files.
// Returns false if the file could not be read.
bool hash_file(const std::string &path, size_t &filesize_out,
               std::string &file_hash_out,
               std::vector<std::string> &piece_hashes_out);

#endif // CLIENT_H
