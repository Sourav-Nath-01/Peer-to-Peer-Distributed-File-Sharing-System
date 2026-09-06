

#include "sha1.h"
#include <cstdint>
#include <cstring>
#include <vector>
#include <string>
#include <fcntl.h>
#include <unistd.h>

static inline uint32_t rol(uint32_t value, unsigned int bits) {
    return (value << bits) | (value >> (32 - bits));
}

class SHA1 {
public:
    SHA1() { reset(); }

    void reset() {
        length_low = length_high = 0;
        message_block_index = 0;
        h0 = 0x67452301;
        h1 = 0xEFCDAB89;
        h2 = 0x98BADCFE;
        h3 = 0x10325476;
        h4 = 0xC3D2E1F0;
        memset(message_block, 0, sizeof(message_block));
        computed = false;
    }

    void update(const uint8_t* data, size_t len) {
        while (len--) {
            message_block[message_block_index++] = (*data & 0xFF);
            length_low += 8;
            if (length_low == 0) length_high++;
            if (message_block_index == 64) {
                process_message_block();
                message_block_index = 0;
            }
            ++data;
        }
    }

    void finalize() {
        if (computed) return;
        pad_message();
        
        computed = true;
    }

    void digest(uint8_t out[20]) {
        finalize();
        uint32_t hv[5] = {h0, h1, h2, h3, h4};
        for (int i = 0; i < 5; ++i) {
            out[i*4 + 0] = (hv[i] >> 24) & 0xFF;
            out[i*4 + 1] = (hv[i] >> 16) & 0xFF;
            out[i*4 + 2] = (hv[i] >> 8) & 0xFF;
            out[i*4 + 3] = hv[i] & 0xFF;
        }
    }

private:
    void process_message_block() {
        const unsigned K[] = { 0x5A827999, 0x6ED9EBA1, 0x8F1BBCDC, 0xCA62C1D6 };
        uint32_t W[80];
        for (int t = 0; t < 16; ++t) {
            W[t] = ((uint32_t)message_block[t*4] << 24)
                 | ((uint32_t)message_block[t*4+1] << 16)
                 | ((uint32_t)message_block[t*4+2] << 8)
                 | ((uint32_t)message_block[t*4+3]);
        }
        for (int t = 16; t < 80; ++t) {
            W[t] = rol(W[t-3] ^ W[t-8] ^ W[t-14] ^ W[t-16], 1);
        }

        uint32_t A = h0;
        uint32_t B = h1;
        uint32_t C = h2;
        uint32_t D = h3;
        uint32_t E = h4;

        for (int t = 0; t < 80; ++t) {
            uint32_t TEMP;
            if (t < 20) TEMP = rol(A,5) + ((B & C) | ((~B) & D)) + E + W[t] + K[0];
            else if (t < 40) TEMP = rol(A,5) + (B ^ C ^ D) + E + W[t] + K[1];
            else if (t < 60) TEMP = rol(A,5) + ((B & C) | (B & D) | (C & D)) + E + W[t] + K[2];
            else TEMP = rol(A,5) + (B ^ C ^ D) + E + W[t] + K[3];
            E = D;
            D = C;
            C = rol(B,30);
            B = A;
            A = TEMP;
        }

        h0 = h0 + A;
        h1 = h1 + B;
        h2 = h2 + C;
        h3 = h3 + D;
        h4 = h4 + E;

      
        memset(W, 0, sizeof(W));
    }

    void pad_message() {
      
        message_block[message_block_index++] = 0x80;
        if (message_block_index > 56) {
            while (message_block_index < 64) message_block[message_block_index++] = 0;
            process_message_block();
            message_block_index = 0;
        }

        while (message_block_index < 56) message_block[message_block_index++] = 0;
       
        uint64_t len = ((uint64_t)length_high << 32) | length_low;
        message_block[56] = (uint8_t)((len >> 56) & 0xFF);
        message_block[57] = (uint8_t)((len >> 48) & 0xFF);
        message_block[58] = (uint8_t)((len >> 40) & 0xFF);
        message_block[59] = (uint8_t)((len >> 32) & 0xFF);
        message_block[60] = (uint8_t)((len >> 24) & 0xFF);
        message_block[61] = (uint8_t)((len >> 16) & 0xFF);
        message_block[62] = (uint8_t)((len >> 8) & 0xFF);
        message_block[63] = (uint8_t)(len & 0xFF);
        process_message_block();
    }

    uint32_t h0, h1, h2, h3, h4;
    uint64_t length_high, length_low;
    uint8_t message_block[64];
    int message_block_index;
    bool computed;
};


static std::string to_hex_lower(const uint8_t* data, size_t len) {
    static const char* hex = "0123456789abcdef";
    std::string out;
    out.reserve(len * 2);
    for (size_t i = 0; i < len; ++i) {
        unsigned char c = data[i];
        out.push_back(hex[(c >> 4) & 0xF]);
        out.push_back(hex[c & 0xF]);
    }
    return out;
}

std::string sha1_hex(const void* data, std::size_t len) {
    SHA1 sha;
    sha.update((const uint8_t*)data, len);
    uint8_t out[20];
    sha.digest(out);
    return to_hex_lower(out, 20);
}

std::string sha1_hex_string(const std::string &s) {
    return sha1_hex(s.data(), s.size());
}

std::string sha1_hex_file(const std::string &path) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) return "";

    SHA1 sha;
    const size_t BUF = 64 * 1024;
    std::vector<char> buf(BUF);

    while (true) {
        ssize_t r = read(fd, buf.data(), BUF);
        if (r < 0) {
            close(fd);
            return ""; 
        }
        if (r == 0) break; 
        sha.update((const uint8_t*)buf.data(), (size_t)r);
    }
    close(fd);

    uint8_t out[20];
    sha.digest(out);
    return to_hex_lower(out, 20);
}

// --- Incremental interface -------------------------------------------------
//
// A thin wrapper around the SHA1 class above so callers can hash data that
// arrives in chunks without knowing anything about the internal state.

struct SHA1Stream::Impl {
    SHA1 sha;
};

SHA1Stream::SHA1Stream() : impl_(new Impl()) {}

SHA1Stream::~SHA1Stream() = default;

void SHA1Stream::update(const void *data, std::size_t len) {
    impl_->sha.update((const uint8_t *)data, len);
}

std::string SHA1Stream::final_hex() {
    uint8_t out[20];
    impl_->sha.digest(out);
    return to_hex_lower(out, 20);
}
