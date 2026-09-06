#include "client.h"
#include "../common/protocol.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <iostream>
#include <thread>

// ---------------------------------------------------------------------------
// Peer-to-peer piece transfer: the seeder half and the leecher half.
//
// PROTOCOL
//   Request:  "GET_PIECE <group_id> <file_name> <piece_index>\n"
//   Success:  "OK <byte_count>\n" followed by exactly byte_count raw bytes
//   Failure:  "ERR 1\n<reason>\n"
//
// The byte count in the header is what makes the binary body safe to read:
// the receiver knows exactly how many bytes to expect and keeps reading
// until it has them all, so a piece split across several TCP segments is
// reassembled correctly.
//
// The group id is part of the request so that two groups can share a file
// with the same name without colliding.
// ---------------------------------------------------------------------------

SharedFiles g_shared_files;

// --- SharedFiles -----------------------------------------------------------

void SharedFiles::add(const std::string &group_id, const std::string &filename,
                      const std::string &path) {
    std::lock_guard<std::mutex> lock(mutex_);
    paths_[key(group_id, filename)] = path;
}

void SharedFiles::remove(const std::string &group_id, const std::string &filename) {
    std::lock_guard<std::mutex> lock(mutex_);
    paths_.erase(key(group_id, filename));
}

bool SharedFiles::find(const std::string &group_id, const std::string &filename,
                       std::string &path_out) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = paths_.find(key(group_id, filename));
    if (it == paths_.end()) return false;
    path_out = it->second;
    return true;
}

// --- Seeder half: serving pieces to other clients --------------------------

// Reads one piece from a local file into buffer.
// Returns the number of bytes read, or -1 on error. A short final piece is
// normal: the last piece of a file is usually smaller than PIECE_SIZE.
static ssize_t read_piece(const std::string &path, int piece_index,
                          std::vector<char> &buffer) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) return -1;

    off_t offset = (off_t)piece_index * (off_t)proto::PIECE_SIZE;
    buffer.resize(proto::PIECE_SIZE);

    // pread can return fewer bytes than asked for even mid-file, so loop
    // until the piece is full or the file ends.
    size_t total = 0;
    while (total < proto::PIECE_SIZE) {
        ssize_t n = pread(fd, buffer.data() + total, proto::PIECE_SIZE - total,
                          offset + (off_t)total);
        if (n < 0) {
            if (errno == EINTR) continue;
            close(fd);
            return -1;
        }
        if (n == 0) break; // end of file
        total += (size_t)n;
    }

    close(fd);
    return (ssize_t)total;
}

// Handles one incoming peer connection: read a request, send a piece, close.
static void serve_piece_request(int sock) {
    proto::LineReader reader(sock);
    std::string line;

    if (reader.read_line(line)) {
        std::vector<std::string> args = proto::split(line);

        int piece_index = 0;
        if (args.size() != 4 || args[0] != "GET_PIECE" ||
            !proto::parse_int(args[3], piece_index) || piece_index < 0) {
            proto::send_err(sock, "Malformed request");
            close(sock);
            return;
        }

        // Only files this client has explicitly shared can be served.
        // Looking the path up in SharedFiles (rather than trusting the
        // requested name as a path) is what stops a peer from asking for an
        // arbitrary file such as "../../etc/passwd".
        std::string path;
        if (!g_shared_files.find(args[1], args[2], path)) {
            proto::send_err(sock, "Not sharing that file");
            close(sock);
            return;
        }

        std::vector<char> buffer;
        ssize_t bytes = read_piece(path, piece_index, buffer);
        if (bytes <= 0) {
            proto::send_err(sock, "Could not read piece");
            close(sock);
            return;
        }

        // Header first, then the raw bytes of the piece.
        if (proto::send_line(sock, std::string(proto::STATUS_OK) + " " +
                                       std::to_string(bytes))) {
            proto::send_all(sock, buffer.data(), (size_t)bytes);
        }
    }

    close(sock);
}

// Accept loop for the piece server. Runs on its own thread for the lifetime
// of the client.
static void piece_server_loop(int listener) {
    while (true) {
        int peer = accept(listener, nullptr, nullptr);
        if (peer < 0) {
            if (errno == EINTR) continue;
            perror("[peer] accept");
            break;
        }
        std::thread(serve_piece_request, peer).detach();
    }
    close(listener);
}

bool start_piece_server(const std::string &ip, int port) {
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    if (listener < 0) {
        perror("[peer] socket");
        return false;
    }

    int reuse = 1;
    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) <= 0) {
        std::cerr << "[peer] Invalid listen address: " << ip << "\n";
        close(listener);
        return false;
    }

    if (bind(listener, (sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("[peer] bind");
        close(listener);
        return false;
    }
    if (listen(listener, 16) < 0) {
        perror("[peer] listen");
        close(listener);
        return false;
    }

    std::thread(piece_server_loop, listener).detach();
    return true;
}

// --- Leecher half: fetching a piece from a peer ----------------------------

// Connects to "ip:port" with a timeout, so an unreachable peer fails fast
// instead of blocking a download worker for the system default (~2 minutes).
static int connect_to_peer(const std::string &address, std::string &error) {
    std::string ip;
    int port = 0;
    if (!proto::parse_address(address, ip, port)) {
        error = "malformed peer address";
        return -1;
    }

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        error = "socket() failed";
        return -1;
    }

    // A receive timeout also covers a peer that accepts the connection but
    // then stops responding.
    timeval timeout{};
    timeout.tv_sec = proto::PEER_IO_TIMEOUT_SEC;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    timeout.tv_sec = proto::PEER_CONNECT_TIMEOUT_SEC;
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) <= 0) {
        error = "invalid peer IP";
        close(sock);
        return -1;
    }

    if (connect(sock, (sockaddr *)&addr, sizeof(addr)) < 0) {
        error = "could not connect to peer";
        close(sock);
        return -1;
    }
    return sock;
}

std::string fetch_piece_from_peer(const std::string &peer_address,
                                  const std::string &group_id,
                                  const std::string &filename, int piece_index,
                                  std::vector<char> &out) {
    std::string error;
    int sock = connect_to_peer(peer_address, error);
    if (sock < 0) return error;

    std::string request = "GET_PIECE " + group_id + " " + filename + " " +
                          std::to_string(piece_index);
    if (!proto::send_line(sock, request)) {
        close(sock);
        return "failed to send request";
    }

    proto::LineReader reader(sock);
    std::string header;
    if (!reader.read_line(header)) {
        close(sock);
        return "peer closed before replying";
    }

    std::vector<std::string> parts = proto::split(header);
    if (parts.size() != 2 || parts[0] != proto::STATUS_OK) {
        close(sock);
        return "peer refused: " + header;
    }

    size_t length = 0;
    if (!proto::parse_size(parts[1], length) || length == 0 ||
        length > proto::PIECE_SIZE) {
        close(sock);
        return "peer sent an invalid piece length";
    }

    out.resize(length);
    // read_body (not recv_exact) because the reader may already hold the
    // first bytes of the piece: one recv() commonly returns the header line
    // and the start of the body together. It keeps reading until the whole
    // piece has arrived, since 512 KB never fits in one TCP segment.
    bool ok = reader.read_body(out.data(), length);
    close(sock);

    if (!ok) return "connection lost while receiving piece";
    return "";
}
