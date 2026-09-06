#include "protocol.h"

#include <unistd.h>
#include <sys/socket.h>
#include <cerrno>
#include <climits>
#include <cstdlib>
#include <algorithm>

namespace proto {

// --- Reliable socket I/O ---------------------------------------------------

bool send_all(int fd, const char *data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue; // interrupted by a signal, retry
            return false;
        }
        if (n == 0) return false; // peer closed
        sent += (size_t)n;
    }
    return true;
}

bool send_line(int fd, const std::string &line) {
    std::string out = line;
    out.push_back('\n');
    return send_all(fd, out.data(), out.size());
}

bool recv_exact(int fd, char *buf, size_t len) {
    size_t got = 0;
    while (got < len) {
        ssize_t n = recv(fd, buf + got, len - got, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false; // peer closed before sending everything
        got += (size_t)n;
    }
    return true;
}

bool LineReader::read_line(std::string &out) {
    while (true) {
        // If a complete line is already buffered, hand it back.
        size_t newline = buffer_.find('\n');
        if (newline != std::string::npos) {
            out = buffer_.substr(0, newline);
            buffer_.erase(0, newline + 1);
            return true;
        }

        // Otherwise pull more bytes from the socket.
        char chunk[4096];
        ssize_t n = recv(fd_, chunk, sizeof(chunk), 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false; // peer closed
        buffer_.append(chunk, (size_t)n);
    }
}

bool LineReader::read_body(char *buf, size_t len) {
    // Anything already pulled off the socket while looking for the header
    // line has to be consumed first, otherwise those bytes are lost.
    size_t from_buffer = buffer_.size() < len ? buffer_.size() : len;
    if (from_buffer > 0) {
        std::copy(buffer_.begin(), buffer_.begin() + from_buffer, buf);
        buffer_.erase(0, from_buffer);
    }

    if (from_buffer == len) return true;
    return recv_exact(fd_, buf + from_buffer, len - from_buffer);
}

// --- Request / response framing --------------------------------------------

bool send_response(int fd, const std::string &status,
                   const std::vector<std::string> &body) {
    // Build the whole reply in one buffer so it goes out as a single write.
    std::string out = status + " " + std::to_string(body.size()) + "\n";
    for (size_t i = 0; i < body.size(); ++i) {
        out += body[i];
        out += '\n';
    }
    return send_all(fd, out.data(), out.size());
}

bool send_ok(int fd, const std::string &message) {
    return send_response(fd, STATUS_OK, {message});
}

bool send_err(int fd, const std::string &message) {
    return send_response(fd, STATUS_ERR, {message});
}

bool read_response(LineReader &reader, std::string &status,
                   std::vector<std::string> &body) {
    std::string header;
    if (!reader.read_line(header)) return false;

    std::vector<std::string> parts = split(header);
    if (parts.size() != 2) return false;

    int count = 0;
    if (!parse_int(parts[1], count) || count < 0) return false;

    status = parts[0];
    body.clear();
    body.reserve((size_t)count);

    // The header told us exactly how many lines follow, so there is no
    // guesswork about where the reply ends.
    for (int i = 0; i < count; ++i) {
        std::string line;
        if (!reader.read_line(line)) return false;
        body.push_back(line);
    }
    return true;
}

// --- Small text helpers ----------------------------------------------------

std::vector<std::string> split(const std::string &s, char delim) {
    std::vector<std::string> parts;
    size_t start = 0;
    while (start < s.size()) {
        while (start < s.size() && s[start] == delim) start++;
        if (start >= s.size()) break;

        size_t end = start;
        while (end < s.size() && s[end] != delim) end++;

        parts.push_back(s.substr(start, end - start));
        start = end;
    }
    return parts;
}

std::string join(const std::vector<std::string> &parts, char delim) {
    std::string out;
    for (size_t i = 0; i < parts.size(); ++i) {
        if (i > 0) out.push_back(delim);
        out += parts[i];
    }
    return out;
}

bool parse_int(const std::string &s, int &out) {
    if (s.empty()) return false;

    errno = 0;
    char *end = nullptr;
    long value = std::strtol(s.c_str(), &end, 10);

    if (errno != 0) return false;
    if (end == s.c_str() || *end != '\0') return false; // trailing garbage
    if (value < INT_MIN || value > INT_MAX) return false;

    out = (int)value;
    return true;
}

bool parse_size(const std::string &s, size_t &out) {
    if (s.empty()) return false;

    errno = 0;
    char *end = nullptr;
    unsigned long long value = std::strtoull(s.c_str(), &end, 10);

    if (errno != 0) return false;
    if (end == s.c_str() || *end != '\0') return false;

    out = (size_t)value;
    return true;
}

bool parse_address(const std::string &addr, std::string &ip, int &port) {
    size_t colon = addr.find(':');
    if (colon == std::string::npos || colon == 0) return false;

    ip = addr.substr(0, colon);
    return parse_int(addr.substr(colon + 1), port) && port > 0 && port < 65536;
}

} // namespace proto
