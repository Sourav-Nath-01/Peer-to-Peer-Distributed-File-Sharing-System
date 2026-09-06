#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <string>
#include <vector>
#include <cstddef>

// ---------------------------------------------------------------------------
// Shared protocol definitions and reliable socket I/O.
//
// Everything that both the tracker and the client must agree on lives here,
// so the two can never drift apart on piece size or message format.
//
// MESSAGE FORMAT
// --------------
// All control traffic is line based. One line = one message, terminated
// by '\n'. Fields inside a line are separated by single spaces.
//
//   Request  (client -> tracker):  "<command> <arg1> <arg2> ...\n"
//   Response (tracker -> client):  "<STATUS> <line_count>\n"
//                                  followed by exactly <line_count> lines
//
// STATUS is "OK" or "ERR". Putting the body line count in the header means
// the reader always knows exactly how much more to read, so a reply can
// never be mistaken for a truncated one. This is what makes partial TCP
// reads safe to handle: we keep reading until we have all the lines we
// were promised.
//
// Peer-to-peer piece transfer uses the same idea, but the body is raw
// binary instead of text:
//
//   Request:  "GET_PIECE <filename> <piece_index>\n"
//   Response: "OK <byte_count>\n" followed by exactly <byte_count> raw bytes
//             or "ERR 1\n<reason>\n" on failure
// ---------------------------------------------------------------------------

namespace proto {

// --- Tunable constants -----------------------------------------------------

// The assignment fixes the piece size at exactly 512 KB. The last piece of
// a file may be smaller.
const size_t PIECE_SIZE = 512 * 1024;

// Upper bound on worker threads used for a single download. Kept modest so
// that several concurrent downloads do not exhaust file descriptors.
const int MAX_PIECE_WORKERS = 8;

// How many times a single piece is retried (each retry prefers a different
// peer) before the download gives up on it.
const int MAX_PIECE_ATTEMPTS = 4;

// Socket timeouts for peer-to-peer transfers, in seconds. Without these a
// dead peer would block a worker thread forever.
const int PEER_CONNECT_TIMEOUT_SEC = 3;
const int PEER_IO_TIMEOUT_SEC = 10;

// How often each tracker pulls a full copy of its peer's state.
const int SYNC_INTERVAL_SEC = 5;

// --- Status codes ----------------------------------------------------------

const char STATUS_OK[] = "OK";
const char STATUS_ERR[] = "ERR";

// --- Reliable socket I/O ---------------------------------------------------
//
// send() and write() are allowed to transfer fewer bytes than requested,
// especially for payloads larger than the socket buffer (a 512 KB piece
// always hits this). Every write in this project goes through send_all so
// that a short write is retried instead of silently truncating data.

// Sends the whole buffer, retrying on short writes. Returns false if the
// connection failed.
bool send_all(int fd, const char *data, size_t len);

// Sends one text line, appending '\n'.
bool send_line(int fd, const std::string &line);

// Reads exactly len bytes, retrying on short reads. Returns false if the
// peer closed early or the connection failed.
bool recv_exact(int fd, char *buf, size_t len);

// Reads lines from a socket. TCP gives us a byte stream, not messages, so a
// single read() can return half a line or three lines at once. This class
// keeps the leftover bytes between calls.
//
// One LineReader owns one socket; do not create two for the same fd, or
// they will steal each other's buffered bytes.
class LineReader {
public:
    explicit LineReader(int fd) : fd_(fd) {}

    // Reads one line (without the trailing '\n') into out.
    // Returns false if the connection closed or failed.
    bool read_line(std::string &out);

    // Reads exactly len raw bytes that follow a header line.
    //
    // This must be used instead of recv_exact() whenever binary data
    // follows a line read through this reader. A single recv() often
    // returns the header line *and* the first few kilobytes of the body
    // together, and those extra bytes are sitting in this object's
    // buffer, not in the socket. Reading the body straight from the
    // socket would silently skip them.
    bool read_body(char *buf, size_t len);

    int fd() const { return fd_; }

private:
    int fd_;
    std::string buffer_; // bytes read from the socket but not yet consumed
};

// --- Request / response framing --------------------------------------------

// Sends "<status> <body.size()>\n" followed by each body line.
bool send_response(int fd, const std::string &status,
                   const std::vector<std::string> &body);

// Convenience wrappers for the common single-line reply.
bool send_ok(int fd, const std::string &message);
bool send_err(int fd, const std::string &message);

// Reads a response header plus its body lines. Returns false if the
// connection failed or the header was malformed.
bool read_response(LineReader &reader, std::string &status,
                   std::vector<std::string> &body);

// --- Small text helpers ----------------------------------------------------

// Splits on single spaces, skipping empty fields.
std::vector<std::string> split(const std::string &s, char delim = ' ');

// Joins parts with a separator.
std::string join(const std::vector<std::string> &parts, char delim = ' ');

// Parsing helpers that report failure instead of throwing. std::stoi and
// friends throw on malformed input; an uncaught throw inside a connection
// thread would terminate the whole process, so untrusted input from the
// network is always parsed through these.
bool parse_int(const std::string &s, int &out);
bool parse_size(const std::string &s, size_t &out);

// Splits "1.2.3.4:5000" into its two parts. Returns false if malformed.
bool parse_address(const std::string &addr, std::string &ip, int &port);

} // namespace proto

#endif // PROTOCOL_H
