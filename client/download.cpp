#include "client.h"
#include "../common/protocol.h"
#include "../common/sha1.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <algorithm>
#include <iostream>
#include <thread>

// ---------------------------------------------------------------------------
// Downloading a file from several peers at once.
//
// PIECE SELECTION STRATEGY
// ------------------------
// Pieces are handed out by a single shared counter, so each piece is claimed
// by exactly one worker thread and never downloaded twice. Worker w takes
// whatever piece is next, then asks peer number (piece_index % peer_count)
// for it. Because consecutive pieces map to consecutive peers, the load
// spreads evenly across every available seeder without any coordination
// between workers.
//
// When a piece fails (peer unreachable, or the SHA1 does not match) the
// retry adds one to the peer index, so each attempt asks a *different*
// peer. That is what the specification means by re-requesting a corrupted
// piece from another peer.
//
// This is deliberately simpler than BitTorrent's rarest-first: every peer
// here already has the complete file, so there is no rare piece to
// prioritise, and the only thing worth optimising is spreading the load.
//
// MEMORY USE
// ----------
// Only one 512 KB piece is held in memory per worker thread, and each
// verified piece is written straight to its final offset with pwrite. A
// 1 GB download therefore uses a few megabytes of memory, not a gigabyte.
// pwrite also means workers never contend over a shared file position.
// ---------------------------------------------------------------------------

std::vector<std::shared_ptr<Download>> g_downloads;
std::mutex g_downloads_mutex;

// Serializes progress messages printed from worker threads so lines from
// different downloads do not interleave mid-sentence.
static std::mutex g_print_mutex;

static void report(const std::string &message) {
    std::lock_guard<std::mutex> lock(g_print_mutex);
    std::cout << "\n" << message << "\n> " << std::flush;
}

bool hash_file(const std::string &path, size_t &filesize_out,
               std::string &file_hash_out,
               std::vector<std::string> &piece_hashes_out) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) return false;

    piece_hashes_out.clear();
    filesize_out = 0;

    // Hash the file one piece at a time: this gives us the per-piece hashes
    // and feeds the whole-file hash in the same single pass, without ever
    // holding more than one piece in memory.
    SHA1Stream whole_file;
    std::vector<char> buffer(proto::PIECE_SIZE);

    while (true) {
        size_t filled = 0;
        while (filled < proto::PIECE_SIZE) {
            ssize_t n = read(fd, buffer.data() + filled, proto::PIECE_SIZE - filled);
            if (n < 0) {
                if (errno == EINTR) continue;
                close(fd);
                return false;
            }
            if (n == 0) break; // end of file
            filled += (size_t)n;
        }

        if (filled == 0) break;

        piece_hashes_out.push_back(sha1_hex(buffer.data(), filled));
        whole_file.update(buffer.data(), filled);
        filesize_out += filled;

        if (filled < proto::PIECE_SIZE) break; // last (short) piece
    }

    close(fd);
    file_hash_out = whole_file.final_hex();
    return true;
}

// Fetches, verifies and writes a single piece. Returns true on success.
static bool download_one_piece(const std::shared_ptr<Download> &download,
                               int piece_index, int dest_fd,
                               const std::vector<std::string> &piece_hashes,
                               const std::vector<std::string> &peers,
                               std::string &last_error) {
    for (int attempt = 0; attempt < proto::MAX_PIECE_ATTEMPTS; ++attempt) {
        // Each attempt targets a different peer (see the strategy note above).
        const std::string &peer = peers[(piece_index + attempt) % peers.size()];

        std::vector<char> piece;
        std::string error = fetch_piece_from_peer(peer, download->group_id,
                                                  download->filename,
                                                  piece_index, piece);
        if (!error.empty()) {
            last_error = peer + ": " + error;
            continue; // try the next peer
        }

        // Verify before writing: a corrupted piece must never reach the file.
        if (sha1_hex(piece.data(), piece.size()) != piece_hashes[piece_index]) {
            last_error = peer + ": piece failed its SHA1 check";
            report("[" + download->filename + "] piece " +
                   std::to_string(piece_index) + " failed its hash check, " +
                   "retrying from another peer");
            continue;
        }

        off_t offset = (off_t)piece_index * (off_t)proto::PIECE_SIZE;
        size_t written = 0;
        while (written < piece.size()) {
            ssize_t n = pwrite(dest_fd, piece.data() + written,
                               piece.size() - written, offset + (off_t)written);
            if (n < 0) {
                if (errno == EINTR) continue;
                return false; // disk error: retrying another peer will not help
            }
            written += (size_t)n;
        }

        download->completed_pieces++;
        return true;
    }
    return false;
}

// Body of one background download. Runs on its own thread.
static void run_download(std::shared_ptr<Download> download, size_t filesize,
                         std::string file_hash,
                         std::vector<std::string> piece_hashes,
                         std::vector<std::string> peers) {
    int dest_fd = open(download->dest_path.c_str(),
                       O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (dest_fd < 0) {
        report("[" + download->filename + "] cannot open " +
               download->dest_path + ": " + std::strerror(errno));
        download->failed = true;
        return;
    }

    // Shared counter: whichever worker is free next takes the next piece.
    std::atomic<int> next_piece{0};
    std::atomic<bool> piece_failed{false};

    auto worker = [&]() {
        while (!piece_failed) {
            int piece_index = next_piece.fetch_add(1);
            if (piece_index >= download->total_pieces) break;

            std::string last_error = "no peer responded";
            if (!download_one_piece(download, piece_index, dest_fd,
                                    piece_hashes, peers, last_error)) {
                piece_failed = true;
                report("[" + download->filename + "] gave up on piece " +
                       std::to_string(piece_index) + " after " +
                       std::to_string(proto::MAX_PIECE_ATTEMPTS) +
                       " attempts (last error - " + last_error + ")");
                break;
            }
        }
    };

    // Never start more workers than there are pieces to fetch.
    int worker_count = std::min(proto::MAX_PIECE_WORKERS, download->total_pieces);
    if (worker_count < 1) worker_count = 1;

    std::vector<std::thread> workers;
    workers.reserve(worker_count);
    for (int i = 0; i < worker_count; ++i) workers.emplace_back(worker);
    for (auto &w : workers) w.join();

    close(dest_fd);

    if (piece_failed) {
        download->failed = true;
        report("[" + download->filename + "] download failed");
        return;
    }

    // Final integrity check over the reassembled file.
    size_t actual_size = 0;
    std::string actual_hash;
    std::vector<std::string> actual_pieces;
    if (!hash_file(download->dest_path, actual_size, actual_hash, actual_pieces) ||
        actual_hash != file_hash || actual_size != filesize) {
        download->failed = true;
        report("[" + download->filename + "] whole-file hash check failed");
        return;
    }

    download->finished = true;
    report("[" + download->filename + "] download complete (SHA1 verified)");

    // Having the complete file, this client can now serve it to others.
    // Registering the path locally is what makes the piece server willing
    // to answer GET_PIECE for it.
    g_shared_files.add(download->group_id, download->filename,
                       download->dest_path);

    std::string request = "upload_file " + download->group_id + " " +
                          download->filename + " " + std::to_string(filesize) +
                          " " + file_hash;
    for (const auto &hash : piece_hashes) request += " " + hash;

    std::string status;
    std::vector<std::string> body;
    if (g_tracker.request(request, status, body) && status == proto::STATUS_OK) {
        report("[" + download->filename + "] now seeding to other peers");
    }
}

void start_download(const std::string &group_id, const std::string &filename,
                    const std::string &dest_path, size_t filesize,
                    const std::string &file_hash,
                    const std::vector<std::string> &piece_hashes,
                    const std::vector<std::string> &peers) {
    auto download = std::make_shared<Download>();
    download->group_id = group_id;
    download->filename = filename;
    download->dest_path = dest_path;
    download->total_pieces = (int)piece_hashes.size();

    {
        std::lock_guard<std::mutex> lock(g_downloads_mutex);
        g_downloads.push_back(download);
    }

    // Detached so the prompt returns immediately and several downloads can
    // run at the same time. Everything the thread needs is passed by value,
    // so nothing dangles when the calling command returns.
    std::thread(run_download, download, filesize, file_hash, piece_hashes, peers)
        .detach();
}
