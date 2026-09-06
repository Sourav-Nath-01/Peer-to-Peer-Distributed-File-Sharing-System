#ifndef SHA1_H
#define SHA1_H

#include <cstddef>
#include <memory>
#include <string>

// SHA1 hashing, used for both per-piece and whole-file integrity checks.

// Returns the SHA1 hex digest of a memory buffer.
std::string sha1_hex(const void *data, std::size_t len);

// Returns the SHA1 hex digest of a std::string.
std::string sha1_hex_string(const std::string &s);

// Returns the SHA1 hex digest of a file, read in chunks.
// Returns an empty string if the file could not be opened.
std::string sha1_hex_file(const std::string &path);

// Incremental SHA1 for data that arrives in chunks.
//
// This is what lets the client hash a file in a single pass: each 512 KB
// piece is hashed on its own *and* fed into a whole-file hash, so a 1 GB
// file is read once and never held in memory.
class SHA1Stream {
public:
    SHA1Stream();
    ~SHA1Stream();

    // Adds more data to the hash.
    void update(const void *data, std::size_t len);

    // Finishes the hash and returns it as hex. Call once; the stream must
    // not be updated afterwards.
    std::string final_hex();

private:
    // The implementation lives in sha1.cpp so callers do not need to see
    // the internal state layout.
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

#endif // SHA1_H
