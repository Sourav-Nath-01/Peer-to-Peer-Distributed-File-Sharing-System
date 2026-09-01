#include "crypto.h"
#include "sha1.h"

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <random>
#include <sstream>
#include <iomanip>
#include <vector>

namespace {

constexpr int kIterations = 100000; // PBKDF2 rounds
constexpr size_t kSaltBytes = 16;
constexpr size_t kHmacBlockSize = 64; // SHA1 block size

// HMAC-SHA1(key, msg) -> 20-byte digest.
void hmac_sha1(const unsigned char* key, size_t key_len,
               const unsigned char* msg, size_t msg_len,
               unsigned char out[20]) {
    unsigned char key_block[kHmacBlockSize] = {0};

    if (key_len > kHmacBlockSize) {
        sha1_raw(key, key_len, key_block); // digest is 20 bytes, rest stays zero
    } else {
        std::memcpy(key_block, key, key_len);
    }

    unsigned char ipad[kHmacBlockSize];
    unsigned char opad[kHmacBlockSize];
    for (size_t i = 0; i < kHmacBlockSize; ++i) {
        ipad[i] = key_block[i] ^ 0x36;
        opad[i] = key_block[i] ^ 0x5c;
    }

    std::string inner_input;
    inner_input.reserve(kHmacBlockSize + msg_len);
    inner_input.append(reinterpret_cast<const char*>(ipad), kHmacBlockSize);
    inner_input.append(reinterpret_cast<const char*>(msg), msg_len);

    unsigned char inner_digest[20];
    sha1_raw(inner_input.data(), inner_input.size(), inner_digest);

    std::string outer_input;
    outer_input.reserve(kHmacBlockSize + 20);
    outer_input.append(reinterpret_cast<const char*>(opad), kHmacBlockSize);
    outer_input.append(reinterpret_cast<const char*>(inner_digest), 20);

    sha1_raw(outer_input.data(), outer_input.size(), out);
}

// PBKDF2-HMAC-SHA1 restricted to a single block (dkLen == 20, the SHA1
// output size). That is all a password hash needs, which keeps this
// function simple; a KDF needing more key material would loop over
// additional blocks (i = 1, 2, ...) and concatenate them.
void pbkdf2_sha1_block1(const std::string &password, const unsigned char* salt,
                         size_t salt_len, int iterations, unsigned char out[20]) {
    std::string salt_plus_index;
    salt_plus_index.reserve(salt_len + 4);
    salt_plus_index.append(reinterpret_cast<const char*>(salt), salt_len);
    salt_plus_index.push_back(0);
    salt_plus_index.push_back(0);
    salt_plus_index.push_back(0);
    salt_plus_index.push_back(1); // block index = 1, big-endian uint32

    unsigned char u[20];
    hmac_sha1(reinterpret_cast<const unsigned char*>(password.data()), password.size(),
              reinterpret_cast<const unsigned char*>(salt_plus_index.data()),
              salt_plus_index.size(), u);

    unsigned char t[20];
    std::memcpy(t, u, 20);

    for (int i = 1; i < iterations; ++i) {
        unsigned char next[20];
        hmac_sha1(reinterpret_cast<const unsigned char*>(password.data()), password.size(),
                  u, 20, next);
        std::memcpy(u, next, 20);
        for (size_t b = 0; b < 20; ++b) t[b] ^= u[b];
    }

    std::memcpy(out, t, 20);
}

std::string to_hex(const unsigned char* data, size_t len) {
    std::ostringstream oss;
    oss << std::hex << std::setfill('0');
    for (size_t i = 0; i < len; ++i) {
        oss << std::setw(2) << static_cast<int>(data[i]);
    }
    return oss.str();
}

bool from_hex(const std::string &hex, unsigned char* out, size_t out_len) {
    if (hex.size() != out_len * 2) return false;
    for (size_t i = 0; i < out_len; ++i) {
        unsigned int byte = 0;
        if (std::sscanf(hex.c_str() + i * 2, "%2x", &byte) != 1) return false;
        out[i] = static_cast<unsigned char>(byte);
    }
    return true;
}

std::vector<std::string> split_on(const std::string &s, char delim) {
    std::vector<std::string> parts;
    std::string cur;
    for (char c : s) {
        if (c == delim) {
            parts.push_back(cur);
            cur.clear();
        } else {
            cur.push_back(c);
        }
    }
    parts.push_back(cur);
    return parts;
}

} // namespace

namespace crypto {

std::string hash_password(const std::string &plaintext) {
    unsigned char salt[kSaltBytes];
    std::random_device rd;
    for (size_t i = 0; i < kSaltBytes; ++i) salt[i] = static_cast<unsigned char>(rd() & 0xFF);

    unsigned char derived[20];
    pbkdf2_sha1_block1(plaintext, salt, kSaltBytes, kIterations, derived);

    std::ostringstream oss;
    oss << "pbkdf2-sha1$" << kIterations << "$" << to_hex(salt, kSaltBytes)
        << "$" << to_hex(derived, 20);
    return oss.str();
}

bool verify_password(const std::string &plaintext, const std::string &encoded) {
    std::vector<std::string> parts = split_on(encoded, '$');
    if (parts.size() != 4 || parts[0] != "pbkdf2-sha1") return false;

    int iterations = 0;
    try {
        iterations = std::stoi(parts[1]);
    } catch (...) {
        return false;
    }
    if (iterations <= 0) return false;

    unsigned char salt[kSaltBytes];
    if (!from_hex(parts[2], salt, kSaltBytes)) return false;

    unsigned char expected[20];
    if (!from_hex(parts[3], expected, 20)) return false;

    unsigned char actual[20];
    pbkdf2_sha1_block1(plaintext, salt, kSaltBytes, iterations, actual);

    // Constant-time compare.
    unsigned char diff = 0;
    for (size_t i = 0; i < 20; ++i) diff |= (expected[i] ^ actual[i]);
    return diff == 0;
}

} // namespace crypto
