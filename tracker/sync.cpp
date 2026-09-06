#include "tracker.h"
#include "../common/protocol.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <iostream>

// ---------------------------------------------------------------------------
// Tracker-to-tracker synchronization.
//
// Two mechanisms work together:
//
//   1. Immediate push. Every state change is sent to the peer as a single
//      record the moment it happens, so the two trackers agree within
//      milliseconds during normal operation. If the peer is unreachable the
//      push is simply dropped - no retry queue, no blocking.
//
//   2. Periodic full exchange. Every SYNC_INTERVAL_SEC each tracker asks the
//      peer for its complete state and merges it. This is the recovery path:
//      anything missed while the peer was down (including pushes that were
//      dropped) is picked up here. Because every record carries a version,
//      merging a full dump is safe to repeat and cannot undo newer local
//      changes.
//
// Together these satisfy the requirement that the system keeps working with
// one tracker down and re-converges when it returns.
// ---------------------------------------------------------------------------

// Opens a TCP connection to the peer tracker.
// Returns -1 if the peer is unreachable (which is a normal, expected state).
static int connect_to_peer() {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(g_state.peer_port);
    if (inet_pton(AF_INET, g_state.peer_ip.c_str(), &addr.sin_addr) <= 0) {
        close(sock);
        return -1;
    }

    if (connect(sock, (sockaddr *)&addr, sizeof(addr)) < 0) {
        close(sock);
        return -1;
    }
    return sock;
}

void push_to_peer(const std::string &record) {
    int sock = connect_to_peer();
    if (sock < 0) return; // peer offline; the periodic exchange will catch up

    // "SYNC <record>" - the peer applies the record and replies OK.
    // We do not read the reply: there is nothing useful to do with it, and
    // waiting would hold the state mutex longer than necessary.
    proto::send_line(sock, "SYNC " + record);
    close(sock);
}

void apply_and_push(const std::string &record) {
    apply_record(record);
    push_to_peer(record);
}

// Pulls the peer's full state once and merges it.
static void exchange_full_state() {
    int sock = connect_to_peer();
    if (sock < 0) return;

    if (!proto::send_line(sock, "SYNC_ALL")) {
        close(sock);
        return;
    }

    // The reply header states how many records follow, so we know exactly
    // when the transfer is complete.
    //
    // The original implementation instead read until the connection closed,
    // while the peer kept the connection open for more commands. Neither
    // side ever moved, and synchronization stopped permanently after the
    // first attempt. Counting records removes that whole failure mode.
    proto::LineReader reader(sock);
    std::string status;
    std::vector<std::string> records;
    bool ok = proto::read_response(reader, status, records);
    close(sock);

    if (!ok || status != proto::STATUS_OK) return;

    std::lock_guard<std::mutex> lock(g_state.mutex);
    for (const auto &record : records) {
        apply_record(record);
    }
}

void run_sync_loop() {
    while (true) {
        sleep(proto::SYNC_INTERVAL_SEC);
        exchange_full_state();
    }
}
