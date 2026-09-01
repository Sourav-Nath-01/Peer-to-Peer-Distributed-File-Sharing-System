#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <cstddef>

// Wire-level constants shared between tracker and client so the two never
// drift apart on piece size, buffer sizing, or message verbs.
namespace protocol {

// Files are split into fixed-size pieces for parallel transfer and
// per-piece SHA1 verification.
constexpr std::size_t PIECE_SIZE = 512 * 1024; // 512 KiB

// Max number of parallel piece-fetch worker threads a client will spawn
// for a single download, regardless of seeder count / hardware threads.
constexpr int MAX_DOWNLOAD_THREADS = 16;

// Socket read/connect timeouts (seconds) used on the peer-to-peer piece
// transfer path (not the tracker control connection).
constexpr int PEER_CONNECT_TIMEOUT_SEC = 3;
constexpr int PEER_READ_TIMEOUT_SEC = 5;

// Tracker <-> tracker replication.
constexpr int TRACKER_SYNC_INTERVAL_SEC = 5;
constexpr int TRACKER_SYNC_RETRY_SEC = 2;

// How often a tracker compacts its write-ahead log into a fresh snapshot
// (see the "Persistence" section of tracker.cpp).
constexpr int TRACKER_SNAPSHOT_INTERVAL_SEC = 20;

// Control-connection line/scratch buffer size.
constexpr std::size_t CONTROL_BUFFER_SIZE = 8192;

namespace verb {
// Client -> tracker
constexpr const char* CREATE_USER      = "create_user";
constexpr const char* LOGIN            = "login";
constexpr const char* LOGOUT           = "logout";
constexpr const char* CREATE_GROUP     = "create_group";
constexpr const char* JOIN_GROUP       = "join_group";
constexpr const char* LEAVE_GROUP      = "leave_group";
constexpr const char* LIST_GROUPS      = "list_groups";
constexpr const char* LIST_REQUESTS    = "list_requests";
constexpr const char* ACCEPT_REQUEST   = "accept_request";
constexpr const char* UPLOAD_FILE      = "upload_file";
constexpr const char* LIST_FILES       = "list_files";
constexpr const char* DOWNLOAD_FILE    = "download_file";
constexpr const char* STOP_SHARE       = "stop_share";

// Tracker <-> tracker replication
constexpr const char* SYNC_FULL_REQUEST = "SYNC_FULL_REQUEST";
constexpr const char* SYNC              = "SYNC";

// Peer <-> peer piece transfer
constexpr const char* REQUEST_PIECE = "REQUEST_PIECE";
constexpr const char* PIECE         = "PIECE";
constexpr const char* ERROR_TAG     = "ERROR";
} // namespace verb

} // namespace protocol

#endif // PROTOCOL_H
