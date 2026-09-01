#ifndef SHA1_H
#define SHA1_H

#include <string>
#include <cstddef>

// Return SHA1 hex digest of a memory buffer
std::string sha1_hex(const void* data, std::size_t len);

// Return SHA1 hex digest of a std::string
std::string sha1_hex_string(const std::string &s);

// Return SHA1 hex digest of a file (reads file in streaming manner)
std::string sha1_hex_file(const std::string &path);

// Write the raw 20-byte SHA1 digest of a memory buffer into out[20].
// Used as the primitive for HMAC-SHA1 (see crypto.h).
void sha1_raw(const void* data, std::size_t len, unsigned char out[20]);

#endif // SHA1_H
