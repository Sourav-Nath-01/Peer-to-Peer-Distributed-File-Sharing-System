#include "client.h"
#include "../common/protocol.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <iostream>

// ---------------------------------------------------------------------------
// The client's connection to the tracker.
//
// FAILOVER
// --------
// Both trackers hold the same state, so if the one we are talking to dies we
// can simply connect to the other and carry on. The catch is that login is
// per connection: the new tracker has never seen this connection before, so
// the saved credentials are replayed before the failed request is retried.
// From the user's point of view a tracker crash costs one extra round trip
// and nothing else.
//
// THREAD SAFETY
// -------------
// Background download threads register themselves as seeders when they
// finish, while the user may be typing a command. Both go through request(),
// which holds a mutex for the whole send-then-read cycle so two threads can
// never interleave requests on the same socket and read each other's reply.
// ---------------------------------------------------------------------------

TrackerConn g_tracker;

// Opens a TCP connection to one tracker. Returns -1 on failure.
static int dial(const std::string &ip, int port) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) <= 0) {
        close(sock);
        return -1;
    }

    if (connect(sock, (sockaddr *)&addr, sizeof(addr)) < 0) {
        close(sock);
        return -1;
    }
    return sock;
}

bool TrackerConn::connect_any(const std::vector<std::pair<std::string, int>> &trackers) {
    std::lock_guard<std::mutex> lock(mutex_);
    trackers_ = trackers;

    for (const auto &tracker : trackers_) {
        int sock = dial(tracker.first, tracker.second);
        if (sock >= 0) {
            fd_ = sock;
            std::cout << "Connected to tracker " << tracker.first << ":"
                      << tracker.second << "\n";
            return true;
        }
    }
    return false;
}

void TrackerConn::set_credentials(const std::string &user_id,
                                  const std::string &password,
                                  const std::string &listen_address) {
    std::lock_guard<std::mutex> lock(mutex_);
    user_id_ = user_id;
    password_ = password;
    listen_address_ = listen_address;
}

void TrackerConn::clear_credentials() {
    std::lock_guard<std::mutex> lock(mutex_);
    user_id_.clear();
    password_.clear();
}

void TrackerConn::close_connection() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (fd_ >= 0) {
        close(fd_);
        fd_ = -1;
    }
}

// Sends one request and reads the reply on the current connection.
// Caller must hold mutex_.
bool TrackerConn::send_and_receive(const std::string &command, std::string &status,
                                   std::vector<std::string> &body) {
    if (fd_ < 0) return false;
    if (!proto::send_line(fd_, command)) return false;

    // A fresh reader per request is safe here because a reply is always
    // fully consumed before the next request is sent (both are inside the
    // same locked section), so no bytes can be left buffered.
    proto::LineReader reader(fd_);
    return proto::read_response(reader, status, body);
}

// Drops the dead connection, finds a live tracker and replays the login.
// Caller must hold mutex_.
bool TrackerConn::reconnect() {
    if (fd_ >= 0) {
        close(fd_);
        fd_ = -1;
    }

    for (const auto &tracker : trackers_) {
        int sock = dial(tracker.first, tracker.second);
        if (sock < 0) continue;

        fd_ = sock;
        std::cout << "\n[failover] Reconnected to tracker " << tracker.first
                  << ":" << tracker.second << "\n";

        // Restore the session on the new connection.
        if (!user_id_.empty()) {
            std::string status;
            std::vector<std::string> body;
            std::string login = "login " + user_id_ + " " + password_ + " " +
                                listen_address_;
            if (!send_and_receive(login, status, body) || status != proto::STATUS_OK) {
                close(fd_);
                fd_ = -1;
                continue; // this tracker cannot restore our session, try the next
            }
        }
        return true;
    }
    return false;
}

bool TrackerConn::request(const std::string &command, std::string &status,
                          std::vector<std::string> &body) {
    std::lock_guard<std::mutex> lock(mutex_);

    if (send_and_receive(command, status, body)) return true;

    // The tracker went away mid-request. Try the other one, then retry once.
    if (!reconnect()) {
        std::cerr << "\n[failover] No tracker is reachable\n";
        return false;
    }
    return send_and_receive(command, status, body);
}
