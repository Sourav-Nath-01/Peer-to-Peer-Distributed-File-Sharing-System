#ifndef CRYPTO_H
#define CRYPTO_H

#include <string>

// Password hashing built on the project's own SHA1 primitive (HMAC-SHA1 +
// PBKDF2), so it needs no external crypto dependency to build.
//
// NOTE: SHA1 is broken as a *collision-resistant* hash (piece/file integrity
// should not lean on it long-term - see roadmap Phase 4, migrate to
// BLAKE3). As the basis of PBKDF2 for password storage it is still an
// accepted, if dated, choice; a production system would prefer
// Argon2id (e.g. via libsodium) instead. This implementation exists to
// close the "plaintext passwords on disk and on the wire" hole without
// pulling in a library the build doesn't already have.
namespace crypto {

// Hash a plaintext password with a fresh random salt. Returns an
// encoded string of the form:
//   pbkdf2-sha1$<iterations>$<hex salt>$<hex derived key>
// This encoded string is what gets stored in Tracker::users and what
// gets propagated between tracker replicas - the plaintext password
// never leaves the connection that submitted it.
std::string hash_password(const std::string &plaintext);

// Constant-time verification of a plaintext password against an
// encoded hash produced by hash_password().
bool verify_password(const std::string &plaintext, const std::string &encoded);

} // namespace crypto

#endif // CRYPTO_H
