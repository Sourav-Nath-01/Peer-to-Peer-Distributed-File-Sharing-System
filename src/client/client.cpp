#include <iostream>
#include <string>
#include <vector>
#include <thread>
#include <chrono>
#include <cstring>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <cstdio>
#include <sys/stat.h>
#include <fcntl.h>
#include "../common/sha1.h"
#include "../common/protocol.h"
#include <iostream>
#include <memory>
#include <map>
#include <thread>
#include <mutex>
#include <atomic>

using namespace std;

// Maps a filename this client has uploaded/downloaded to its on-disk path.
// Written from the REPL thread (upload_file, and after a completed
// download), read from every listener worker thread answering
// REQUEST_PIECE - guarded by file_paths_mtx rather than left as a bare
// std::map shared across threads.
map<string, string> file_paths;
mutex file_paths_mtx;

// Serializes output from background download threads against each other
// (a download's own progress lines can otherwise interleave with another
// download's). The interactive REPL's own prompt/replies are not routed
// through this lock - a background thread finishing mid-command can still
// interleave with REPL output cosmetically; that's a known, accepted
// limitation rather than a correctness issue.
mutex cout_global_mutex;
vector<pair<string, int>> parse_tracker_file(const string &path)
{
    vector<pair<string, int>> trackers;
    FILE *file = fopen(path.c_str(), "r");
    if (!file)
    {
        return trackers;
    }
    char line_buffer[256];
    while (fgets(line_buffer, sizeof(line_buffer), file) != NULL)
    {
        string line(line_buffer);
        if (line.find_first_not_of(" \t\r\n") == string::npos)
        {
            continue;
        }
        char ip_buffer[100];
        int port = 0;
        if (sscanf(line.c_str(), "%99s %d", ip_buffer, &port) == 2)
        {
            trackers.emplace_back(ip_buffer, port);
        }
    }
    fclose(file);
    return trackers;
}

void start_listener(const string &my_ip, int my_port)
{
    thread([my_ip, my_port]()
           {
        int listenfd = socket(AF_INET, SOCK_STREAM, 0);
        if (listenfd < 0) {
            perror("listener socket");
            return;
        }
        int opt = 1;
        setsockopt(listenfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(my_port);
        if (inet_pton(AF_INET, my_ip.c_str(), &addr.sin_addr) <= 0) {
            cerr << "[listener] Invalid local address: " << my_ip << "\n";
            close(listenfd);
            return;
        }

        if (bind(listenfd, (sockaddr*)&addr, sizeof(addr)) < 0) {
            perror("[listener] bind");
            close(listenfd);
            return;
        }
        if (listen(listenfd, 5) < 0) {
            perror("[listener] listen");
            close(listenfd);
            return;
        }
        cerr << "[listener] Listening on " << my_ip << ":" << my_port << "\n";

        while (true) {
            int c = accept(listenfd, nullptr, nullptr);
            if (c < 0) {
                perror("[listener] accept");
                this_thread::sleep_for(chrono::milliseconds(200));
                continue;
            }

            thread([c]() {
                char buf[1024];
                int n = read(c, buf, sizeof(buf)-1);
                if (n > 0) {
                    buf[n] = '\0';
                    string req(buf, n);

                    
                    vector<string> tokens;
                    for (size_t i = 0, j = 0; i <= req.size(); i++) {
                        if (i == req.size() || req[i] == ' ' || req[i] == '\n') {
                            if (j < i) tokens.push_back(req.substr(j, i - j));
                            j = i + 1;
                        }
                    }

                    if (tokens.size() == 3 && tokens[0] == protocol::verb::REQUEST_PIECE) {
                        string filename = tokens[1];
                        int piece_index = -1;
                        bool index_ok = true;
                        try {
                            piece_index = stoi(tokens[2]);
                        } catch (const std::exception &) {
                            index_ok = false;
                        }

                        // Only ever serve a path we ourselves registered via
                        // file_paths (populated by our own upload_file /
                        // completed-download calls). No fallback to the raw
                        // requested filename: that fallback used to let any
                        // peer read an arbitrary path on this host (e.g.
                        // "REQUEST_PIECE /etc/passwd 0").
                        string filepath;
                        bool have_path = false;
                        {
                            lock_guard<mutex> lock(file_paths_mtx);
                            auto it = file_paths.find(filename);
                            if (it != file_paths.end()) {
                                filepath = it->second;
                                have_path = true;
                            }
                        }

                        if (!index_ok || piece_index < 0 || !have_path) {
                            string err = "ERROR File not found\n";
                            write(c, err.c_str(), err.size());
                        } else {
                            const size_t PIECE_SIZE = protocol::PIECE_SIZE;
                            off_t offset = (off_t)piece_index * PIECE_SIZE;

                            int fd = open(filepath.c_str(), O_RDONLY);
                            if (fd >= 0) {
                                lseek(fd, offset, SEEK_SET);
                                vector<char> piece(PIECE_SIZE);

                                // Loop the read: a single read() on a regular
                                // file can return fewer bytes than requested
                                // even before EOF (e.g. interrupted by a
                                // signal), which used to make this send a
                                // truncated piece with a header claiming the
                                // full size.
                                size_t total = 0;
                                while (total < PIECE_SIZE) {
                                    ssize_t r = read(fd, piece.data() + total, PIECE_SIZE - total);
                                    if (r == 0) break; // EOF - last (possibly partial) piece
                                    if (r < 0) {
                                        if (errno == EINTR) continue;
                                        total = 0;
                                        break;
                                    }
                                    total += (size_t)r;
                                }

                                if (total > 0) {
                                    string header = "PIECE " + filename + " " +
                                                    to_string(piece_index) + " " +
                                                    to_string(total) + "\n";
                                    write(c, header.c_str(), header.size());
                                    write(c, piece.data(), total);
                                } else {
                                    string err = "ERROR File not found\n";
                                    write(c, err.c_str(), err.size());
                                }
                                close(fd);
                            } else {
                                string err = "ERROR File not found\n";
                                write(c, err.c_str(), err.size());
                            }
                        }
                    }
                }
                close(c);
            }).detach();
        } })
        .detach();
}

int connect_with_failover(const vector<pair<string, int>> &trackers)
{
    if (trackers.empty())
        return -1;
    while (true)
    {
        for (auto &t : trackers)
        {
            int sockfd = socket(AF_INET, SOCK_STREAM, 0);
            if (sockfd < 0)
                continue;

            sockaddr_in serv{};
            serv.sin_family = AF_INET;
            serv.sin_port = htons(t.second);
            if (inet_pton(AF_INET, t.first.c_str(), &serv.sin_addr) <= 0)
            {
                close(sockfd);
                continue;
            }

            if (connect(sockfd, (sockaddr *)&serv, sizeof(serv)) == 0)
            {
                cerr << "[client] Connected to tracker " << t.first << ":" << t.second << "\n";
                return sockfd;
            }
            else
            {
                close(sockfd);
            }
        }
        cerr << "[client] No reachable tracker. Retrying in 2s...\n";
        this_thread::sleep_for(chrono::seconds(2));
    }
    return -1;
}
vector<string> compute_piece_hashes(const string &filepath, size_t &filesize)
{
    const size_t PIECE_SIZE = protocol::PIECE_SIZE;
    vector<string> hashes;
    filesize = 0;

    struct stat st{};
    if (stat(filepath.c_str(), &st) < 0)
    {
        perror("[client] stat");
        return hashes;
    }
    filesize = st.st_size;

    int fd = open(filepath.c_str(), O_RDONLY);
    if (fd < 0)
    {
        perror("[client] open");
        return hashes;
    }

    vector<char> buffer(PIECE_SIZE);
    ssize_t n;
    while ((n = read(fd, buffer.data(), PIECE_SIZE)) > 0)
    {
        hashes.push_back(sha1_hex(buffer.data(), (size_t)n));
    }
    if (n < 0)
        perror("[client] read");
    close(fd);
    return hashes;
}

#include <sys/time.h>
#include <fcntl.h>

string request_piece_from_peer(const string &peer, const string &filename, int piece_index, size_t piece_size, vector<char> &out)
{
    size_t pos = peer.find(':');
    if (pos == string::npos)
        return "Invalid peer format";
    string ip = peer.substr(0, pos);
    int port;
    try {
        port = stoi(peer.substr(pos + 1));
    } catch (const std::exception &) {
        return "Invalid peer format";
    }

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0)
        return "socket error";

    int flags = fcntl(sock, F_GETFL, 0);
    if (flags == -1)
    {
        close(sock);
        return "fcntl F_GETFL failed";
    }
    if (fcntl(sock, F_SETFL, flags | O_NONBLOCK) == -1)
    {
        close(sock);
        return "fcntl F_SETFL failed";
    }

    sockaddr_in serv_addr{};
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &serv_addr.sin_addr) <= 0)
    {
        close(sock);
        return "invalid ip";
    }

    if (connect(sock, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0)
    {
        if (errno == EINPROGRESS)
        {
            fd_set write_fds;
            FD_ZERO(&write_fds);
            FD_SET(sock, &write_fds);
            struct timeval timeout;
            timeout.tv_sec = protocol::PEER_CONNECT_TIMEOUT_SEC;
            timeout.tv_usec = 0;
            if (select(sock + 1, NULL, &write_fds, NULL, &timeout) <= 0)
            {
                close(sock);
                return "connect timed out";
            }
            int optval;
            socklen_t optlen = sizeof(optval);
            if (getsockopt(sock, SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0 || optval != 0)
            {
                close(sock);
                return "connect failed after select";
            }
        }
        else
        {
            close(sock);
            return "connect failed";
        }
    }
    if (fcntl(sock, F_SETFL, flags) == -1)
    {
        close(sock);
        return "fcntl restore failed";
    }

    struct timeval read_timeout;
    read_timeout.tv_sec = protocol::PEER_READ_TIMEOUT_SEC;
    read_timeout.tv_usec = 0;
    if (setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &read_timeout, sizeof(read_timeout)) < 0)
    {
        close(sock);
        return "setsockopt for SO_RCVTIMEO failed";
    }

    string req = "REQUEST_PIECE " + filename + " " + to_string(piece_index) + "\n";
    if (send(sock, req.c_str(), req.size(), 0) < 0)
    {
        close(sock);
        return "send failed";
    }

    string header;
    char ch;
    ssize_t r;
    while (true)
    {
        r = read(sock, &ch, 1);
        if (r == 0)
        {
            close(sock);
            return "peer closed connection before header";
        }

        if (r < 0)
        {
            close(sock);
            return "read error while reading header (or timeout)";
        }
        if (ch == '\n')
            break;
        header.push_back(ch);
        if (header.size() > 1024)
        {
            close(sock);
            return "header too long";
        }
    }

    vector<string> htok;
    {
        string t;
        for (size_t i = 0, j = 0; i <= header.size(); ++i)
        {
            if (i == header.size() || header[i] == ' ')
            {
                if (j < i)
                    htok.push_back(header.substr(j, i - j));
                j = i + 1;
            }
        }
    }
    if (htok.empty())
    {
        close(sock);
        return "empty header";
    }

    if (htok[0] == "ERROR")
    {
        string err_msg = header;
        close(sock);
        return err_msg;
    }

    if (!(htok.size() >= 4 && htok[0] == "PIECE"))
    {
        close(sock);
        return "invalid header from peer: " + header;
    }

    long expected_bytes = atol(htok[3].c_str());
    if (expected_bytes <= 0)
    {
        close(sock);
        return "invalid piece size in header";
    }

    out.clear();
    out.reserve(expected_bytes);
    size_t total_read = 0;
    const size_t BUF_SZ = 64 * 1024;
    vector<char> buf(BUF_SZ);

    while (total_read < (size_t)expected_bytes)
    {
        ssize_t nr = read(sock, buf.data(), std::min(BUF_SZ, (size_t)expected_bytes - total_read));
        if (nr == 0)
        {
            close(sock);
            return "peer closed connection while sending piece";
        }
        if (nr < 0)
        {
            if (errno == EINTR)
                continue;
            close(sock);
            return "read error while receiving piece (or timeout)";
        }
        out.insert(out.end(), buf.begin(), buf.begin() + nr);
        total_read += nr;
    }

    close(sock);
    return "";
}
struct DownloadStatus
{
    string groupid;
    string filename;
    string dest_path;
    size_t total_pieces;
    atomic<int> completed_pieces;
    atomic<bool> finished;
    atomic<bool> failed;

    DownloadStatus(string g, string f, string d, size_t t)
        : groupid(std::move(g)), filename(std::move(f)),
          dest_path(std::move(d)), total_pieces(t),
          completed_pieces(0), finished(false), failed(false) {}
};

map<string, vector<shared_ptr<DownloadStatus>>> user_downloads;
string current_user = "";
// Kept only so a background download's own tracker connection (see
// run_download_worker) can log itself in before registering as a new
// seeder - the shared interactive-REPL socket already authenticated as
// this user, but a *second* connection is its own session as far as the
// tracker is concerned and needs its own login.
string current_password = "";
mutex downloads_mtx;

// --- Resume support: a "piecemap" sidecar next to the destination file ---
//
// One byte per piece - ASCII '1' once that piece has been hash-verified
// and durably pwritten, '0' otherwise. A restart re-verifies every piece
// the sidecar claims to have (cheap: one SHA1 of up to PIECE_SIZE bytes
// each) before trusting it, so a sidecar left behind by a hard kill mid
// -write can't make a corrupt piece look "done". Once the whole file's
// SHA1 checks out the sidecar is deleted - it only needs to exist while a
// download is incomplete.

string piecemap_path_for(const string &dest_path) { return dest_path + ".piecemap"; }

// Returns one byte (0/1) per piece if a sidecar matching total_pieces
// exists, or an empty vector if there is none / it doesn't match (in
// which case the caller should treat this as a fresh download).
vector<char> load_piecemap(const string &path, size_t total_pieces)
{
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) return {};
    string data;
    char buf[65536];
    ssize_t n;
    while ((n = read(fd, buf, sizeof(buf))) > 0) data.append(buf, n);
    close(fd);
    if (data.size() != total_pieces) return {};

    vector<char> map(total_pieces);
    for (size_t i = 0; i < total_pieces; i++) map[i] = (data[i] == '1') ? 1 : 0;
    return map;
}

void write_piecemap_full(const string &path, const vector<char> &map)
{
    int fd = open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd < 0) return;
    string data(map.size(), '0');
    for (size_t i = 0; i < map.size(); i++) data[i] = map[i] ? '1' : '0';
    size_t off = 0;
    while (off < data.size())
    {
        ssize_t w = write(fd, data.data() + off, data.size() - off);
        if (w <= 0) break;
        off += (size_t)w;
    }
    close(fd);
}

void mark_piece_done(const string &path, size_t index)
{
    int fd = open(path.c_str(), O_WRONLY);
    if (fd < 0) return;
    char one = '1';
    pwrite(fd, &one, 1, (off_t)index);
    close(fd);
}

// Re-verifies every piece the sidecar claims to already have (correcting
// the in-memory + on-disk map if a re-hash fails) and returns the piece
// indices that still need to be fetched.
vector<int> resume_scan(int dest_fd, const string &piecemap_path_str,
                         const vector<string> &piece_hashes, size_t total_pieces,
                         vector<char> &have_map)
{
    vector<int> needed;
    vector<char> buf(protocol::PIECE_SIZE);
    bool sidecar_dirty = false;

    for (size_t i = 0; i < total_pieces; i++)
    {
        bool have = have_map[i] != 0;
        if (have)
        {
            ssize_t r = pread(dest_fd, buf.data(), protocol::PIECE_SIZE, (off_t)i * protocol::PIECE_SIZE);
            bool ok = r > 0 && i < piece_hashes.size() &&
                      sha1_hex(buf.data(), (size_t)r) == piece_hashes[i];
            if (!ok)
            {
                have = false;
                have_map[i] = 0;
                sidecar_dirty = true;
            }
        }
        if (!have) needed.push_back((int)i);
    }
    if (sidecar_dirty) write_piecemap_full(piecemap_path_str, have_map);
    return needed;
}

// Fetches (or resumes fetching) one file from a set of seeders, verifies
// it, and registers this client as a new seeder. Runs on its own detached
// thread so the REPL prompt is never blocked on a transfer - it opens its
// own tracker control connection for the final auto-upload call rather
// than touching the interactive REPL's shared `sockfd`, since two threads
// writing/reading that socket unsynchronized would corrupt the protocol.
void run_download_worker(string groupid, string filename, string dest_path,
                          size_t filesize, string filehash,
                          vector<string> piece_hashes, vector<string> seeders,
                          shared_ptr<DownloadStatus> dl,
                          vector<pair<string, int>> trackers,
                          string username, string password, string my_listen_addr)
{
    int total_pieces = (int)((filesize + (protocol::PIECE_SIZE - 1)) / protocol::PIECE_SIZE);
    string piecemap_path_str = piecemap_path_for(dest_path);

    vector<char> have_map = load_piecemap(piecemap_path_str, (size_t)total_pieces);
    bool resuming = !have_map.empty();

    int fd;
    if (resuming)
    {
        fd = open(dest_path.c_str(), O_CREAT | O_RDWR, 0666);
    }
    else
    {
        have_map.assign(total_pieces, 0);
        fd = open(dest_path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0666);
        if (fd >= 0) write_piecemap_full(piecemap_path_str, have_map);
    }
    if (fd < 0)
    {
        perror("[download] open dest");
        dl->failed = true;
        return;
    }

    vector<int> pieces_needed = resume_scan(fd, piecemap_path_str, piece_hashes, (size_t)total_pieces, have_map);
    int already_have = total_pieces - (int)pieces_needed.size();
    dl->completed_pieces = already_have;

    {
        lock_guard<mutex> lock(cout_global_mutex);
        if (resuming && already_have > 0)
            cout << "\n[" << filename << "] Resuming: " << already_have << "/" << total_pieces
                 << " pieces already verified on disk.\n> " << flush;
        cout << "\n[" << filename << "] Downloading (" << filesize << " bytes) using "
             << seeders.size() << " seeder(s), " << pieces_needed.size() << " piece(s) to fetch\n> " << flush;
    }

    std::atomic<size_t> next_needed_idx(0);

    auto worker = [&](int tid)
    {
        while (true)
        {
            size_t k = next_needed_idx.fetch_add(1);
            if (k >= pieces_needed.size()) break;
            int i = pieces_needed[k];

            const int MAX_ATTEMPTS = 4;
            int attempt = 0;
            bool ok = false;
            while (attempt < MAX_ATTEMPTS && !ok)
            {
                int seeder_idx = (i + attempt) % (int)seeders.size();
                const string &peer = seeders[seeder_idx];

                vector<char> piece;
                string err = request_piece_from_peer(peer, filename, i, protocol::PIECE_SIZE, piece);
                if (!err.empty())
                {
                    attempt++;
                    this_thread::sleep_for(chrono::milliseconds(200 * attempt));
                    continue;
                }

                string h = sha1_hex(piece.data(), piece.size());
                if ((size_t)i < piece_hashes.size() && h != piece_hashes[i])
                {
                    attempt++;
                    this_thread::sleep_for(chrono::milliseconds(100 * attempt));
                    continue;
                }

                if (pwrite(fd, piece.data(), piece.size(), (off_t)i * protocol::PIECE_SIZE) < 0)
                {
                    attempt++;
                    this_thread::sleep_for(chrono::milliseconds(100 * attempt));
                    continue;
                }

                mark_piece_done(piecemap_path_str, (size_t)i);
                dl->completed_pieces++;
                ok = true;
            }

            if (!ok)
            {
                lock_guard<mutex> lock(cout_global_mutex);
                cout << "\n[" << filename << "] Thread " << tid << ": failed piece " << i << " after retries\n> " << flush;
            }
        }
    };

    unsigned int hw = std::thread::hardware_concurrency();
    int hw_threads = hw ? (int)hw : 4;
    int seed_factor = std::max(1, (int)seeders.size() * 2);
    int num_threads = std::min(seed_factor, hw_threads * 2);
    num_threads = std::min(num_threads, protocol::MAX_DOWNLOAD_THREADS);

    vector<thread> threads;
    for (int t = 0; t < num_threads; t++)
        threads.emplace_back(worker, t);
    for (auto &th : threads)
        th.join();

    close(fd);

    string finalhash = sha1_hex_file(dest_path);
    bool verified = (finalhash == filehash);

    {
        lock_guard<mutex> lock(cout_global_mutex);
        if (verified)
            cout << "\n[" << filename << "] Download complete, verified SHA1: " << finalhash << "\n> " << flush;
        else
            cout << "\n[" << filename << "] Download finished but hash mismatch! Expected " << filehash
                 << " got " << finalhash << "\n> " << flush;
    }

    if (!verified)
    {
        // Leave the sidecar in place: whatever pieces genuinely verified
        // are still good, so a retry of the same command can resume from
        // here instead of starting over.
        dl->failed = true;
        return;
    }

    unlink(piecemap_path_str.c_str());

    // Without this, the tracker would list us as a seeder for `filename`
    // but our own listener would refuse every REQUEST_PIECE for it:
    // file_paths only knows the file under `filename`, not the dest_path
    // it was actually downloaded to.
    {
        lock_guard<mutex> lock(file_paths_mtx);
        file_paths[filename] = dest_path;
    }
    dl->finished = true;

    size_t new_filesize = 0;
    vector<string> new_piece_hashes = compute_piece_hashes(dest_path, new_filesize);
    string new_full_hash = sha1_hex_file(dest_path);

    if (new_full_hash.empty())
    {
        lock_guard<mutex> lock(cout_global_mutex);
        cout << "\n[" << filename << "] Could not hash the downloaded file to register as seeder.\n> " << flush;
        return;
    }

    // This is a brand new tracker connection, unrelated to the REPL's
    // authenticated sockfd - it has to log in for itself before the
    // tracker will accept an upload_file on it.
    int reg_sock = connect_with_failover(trackers);
    string confirmation;
    if (reg_sock >= 0)
    {
        string login_cmd = "login " + username + " " + password + " " + my_listen_addr + "\n";
        bool login_ok = false;
        if (send(reg_sock, login_cmd.c_str(), login_cmd.size(), 0) >= 0)
        {
            char login_buf[512];
            int login_n = recv(reg_sock, login_buf, sizeof(login_buf) - 1, 0);
            login_ok = login_n > 0 && string(login_buf, login_n).find("Login successful") != string::npos;
        }

        if (!login_ok)
        {
            close(reg_sock);
            reg_sock = -1;
            confirmation = "(could not re-authenticate to register as seeder)";
        }
    }
    if (reg_sock >= 0)
    {
        string auto_upload_cmd = "upload_file " + groupid + " " + filename + " " +
                                  to_string(new_filesize) + " " + new_full_hash;
        for (auto &h : new_piece_hashes) auto_upload_cmd += " " + h;
        auto_upload_cmd += "\n";

        if (send(reg_sock, auto_upload_cmd.c_str(), auto_upload_cmd.size(), 0) >= 0)
        {
            char temp_buf[2048];
            int n_temp = recv(reg_sock, temp_buf, sizeof(temp_buf) - 1, 0);
            if (n_temp > 0) confirmation = string(temp_buf, n_temp);
        }
        close(reg_sock);
    }
    else if (confirmation.empty())
    {
        confirmation = "(could not reach a tracker to confirm)";
    }

    lock_guard<mutex> lock(cout_global_mutex);
    cout << "\n[" << filename << "] Registered as seeder. Tracker: " << confirmation << "\n> " << flush;
}

int main(int argc, char *argv[])
{
    if (argc != 3)
    {
        cerr << "Usage: ./client <my_ip:my_port> tracker_info.txt\n";
        return 1;
    }

    string my_arg = argv[1];
    size_t colon = my_arg.find(':');
    if (colon == string::npos)
    {
        cerr << "Invalid first argument. Expected my_ip:my_port\n";
        return 1;
    }
    string my_ip = my_arg.substr(0, colon);
    int my_port = stoi(my_arg.substr(colon + 1));

    vector<pair<string, int>> trackers = parse_tracker_file(argv[2]);
    if (trackers.empty())
    {
        cerr << "No trackers found in " << argv[2] << "\n";
        return 1;
    }

    start_listener(my_ip, my_port);

    int sockfd = connect_with_failover(trackers);
    if (sockfd < 0)
    {
        cerr << "Failed to connect to any tracker\n";
        return 1;
    }

    cout << "Connected. Type commands (create_user login logout create_group upload_file ...). Type 'exit' to quit.\n";
    string cmd;

    while (true)
    {
        cout << "> ";
        if (!getline(cin, cmd))
            break;
        if (cmd.empty())
            continue;
        if (cmd == "exit")
            break;
        vector<string> tokens;
        for (size_t i = 0, j = 0; i <= cmd.size(); i++)
        {
            if (i == cmd.size() || cmd[i] == ' ')
            {
                if (j < i)
                    tokens.push_back(cmd.substr(j, i - j));
                j = i + 1;
            }
        }

        if (cmd.rfind("upload_file", 0) == 0)
        {

            vector<string> tokens;
            for (size_t i = 0, j = 0; i <= cmd.size(); i++)
            {
                if (i == cmd.size() || cmd[i] == ' ')
                {
                    if (j < i)
                        tokens.push_back(cmd.substr(j, i - j));
                    j = i + 1;
                }
            }
            if (tokens.size() != 3)
            {
                cout << "Usage: upload_file <groupid> <filepath>\n";
                continue;
            }
            string groupid = tokens[1];
            string filepath = tokens[2];

            size_t filesize = 0;
            vector<string> piece_hashes = compute_piece_hashes(filepath, filesize);
            if (piece_hashes.empty())
            {
                cout << "Error: Could not read or hash file\n";
                continue;
            }

            string full_hash = sha1_hex_file(filepath);
            if (full_hash.empty())
            {
                cout << "Error: Could not compute file SHA1\n";
                continue;
            }

            string filename;
            size_t pos = filepath.find_last_of("/\\");
            if (pos == string::npos)
                filename = filepath;
            else
                filename = filepath.substr(pos + 1);

            string out = "upload_file " + groupid + " " + filename + " " + to_string(filesize) + " " + full_hash;
            for (auto &h : piece_hashes)
                out += " " + h;
            out += "\n";
            {
                lock_guard<mutex> lock(file_paths_mtx);
                file_paths[filename] = filepath;
            }

            if (send(sockfd, out.c_str(), out.size(), 0) < 0)
            {
                perror("[client] send");
                close(sockfd);
                cerr << "[client] Attempting failover...\n";
                sockfd = connect_with_failover(trackers);
                if (sockfd < 0)
                    break;
                continue;
            }
        }
        else if (tokens[0] == "download_file")
        {
            if (tokens.size() != 4)
            {
                cout << "Usage: download_file <groupid> <filename> <destination_path>\n";
                continue;
            }
            if (current_user.empty())
            {
                cout << "Error: You must be logged in to download a file.\n";
                continue;
            }
            string groupid = tokens[1];
            string filename = tokens[2];
            string dest_path = tokens[3];

            string out = cmd + "\n";
            if (send(sockfd, out.c_str(), out.size(), 0) < 0)
            {
                perror("[client] send");
                continue;
            }

            // A successful reply here is two lines (FILEINFO then SEEDERS,
            // with no trailing newline after SEEDERS), so "wait for
            // SEEDERS to appear" is how we know we have the whole thing.
            // But an error reply (wrong group, file not registered yet,
            // etc.) is a single line with no terminator we can detect at
            // all - without this timeout, a plain SEEDERS-substring wait
            // blocks forever on any error, since nothing else is ever
            // going to arrive on this idle connection. A short idle
            // timeout stands in for the missing delimiter: once no more
            // bytes turn up for a moment, whatever we have is complete.
            struct timeval dl_timeout{0, 500000}; // 500ms
            setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &dl_timeout, sizeof(dl_timeout));

            string reply;
            char buf[4096];
            while (true)
            {
                int n = recv(sockfd, buf, sizeof(buf) - 1, 0);
                if (n <= 0)
                    break; // connection closed, error, or our idle timeout fired
                buf[n] = '\0';
                reply += buf;
                // stop once we've seen the SEEDERS line
                if (reply.find("SEEDERS") != string::npos)
                    break;
            }

            struct timeval no_timeout{0, 0};
            setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &no_timeout, sizeof(no_timeout));

            if (reply.empty())
            {
                cout << "Error: no reply from tracker\n";
                continue;
            }

            if (reply.rfind("Error", 0) == 0)
            {
                cout << "Tracker: " << reply << endl;
                continue;
            }

            char *line1 = strtok(&reply[0], "\n");
            char *line2 = strtok(NULL, "\n");
            if (!line1 || !line2)
            {
                cout << "Invalid reply from tracker\n";
                continue;
            }

            vector<string> fi_tokens;
            {
                char *tok = strtok(line1, " ");
                while (tok)
                {
                    fi_tokens.push_back(string(tok));
                    tok = strtok(NULL, " ");
                }
            }

            if (fi_tokens.size() < 4)
            {
                cout << "Invalid FILEINFO\n";
                continue;
            }

            size_t filesize = strtoull(fi_tokens[2].c_str(), NULL, 10);
            string filehash = fi_tokens[3];
            vector<string> piece_hashes;
            for (size_t i = 4; i < fi_tokens.size(); i++)
                piece_hashes.push_back(fi_tokens[i]);

            vector<string> seeders;
            {
                char *tok = strtok(line2, " ");
                if (tok && string(tok) == "SEEDERS")
                    tok = strtok(NULL, " ");
                while (tok)
                {
                    seeders.push_back(string(tok));
                    tok = strtok(NULL, " ");
                }
            }

            if (seeders.empty())
            {
                cout << "No seeders available\n";
                continue;
            }

            int total_pieces = (int)((filesize + (protocol::PIECE_SIZE - 1)) / protocol::PIECE_SIZE);
            auto dl = make_shared<DownloadStatus>(groupid, filename, dest_path, (size_t)total_pieces);
            {
                lock_guard<mutex> lock(downloads_mtx);
                user_downloads[current_user].push_back(dl);
            }

            // The actual transfer runs on a detached background thread (see
            // run_download_worker) so this prompt returns immediately and
            // show_downloads can report real in-progress state - re-issuing
            // the same command against the same dest_path resumes it via
            // the .piecemap sidecar rather than starting over.
            thread(run_download_worker, groupid, filename, dest_path, filesize, filehash,
                   piece_hashes, seeders, dl, trackers, current_user, current_password, my_arg)
                .detach();

            cout << "Download started in background (" << total_pieces
                 << " pieces). Use show_downloads to check progress.\n";
            continue;
        }
        else if (tokens[0] == "show_downloads")
        {
            if (current_user.empty())
            {
                cout << "Error: You must be logged in to view downloads." << endl;
                continue;
            }

            {
                lock_guard<mutex> lock(downloads_mtx);
                auto it = user_downloads.find(current_user);
                if (it == user_downloads.end() || it->second.empty())
                {
                    cout << "No downloads for user " << current_user << "." << endl;
                }
                else
                {
                    for (auto &dl : it->second)
                    {
                        int completed = dl->completed_pieces.load();
                        bool finished = dl->finished.load();
                        bool failed = dl->failed.load();
                        char code = finished ? 'C' : (failed ? 'F' : 'D');
                        string status = finished ? "Completed" : (failed ? "Failed" : "In Progress");
                        cout << "[" << code << "] "
                             << "[" << dl->groupid << "] "
                             << dl->filename << " "
                             << completed << "/" << dl->total_pieces << " pieces "
                             << "(" << status << ")"
                             << endl;
                    }
                }
            }

            cout.flush();
            continue;
        }

        else if (tokens[0] == "logout")
        {
            if (current_user.empty())
            {
                cout << "Error: You are not logged in.\n";
                continue;
            }

            string out = "logout\n";
            if (send(sockfd, out.c_str(), out.size(), 0) < 0)
            {
                perror("[client] send");
            }

            current_user.clear();
            current_password.clear();
            cout << "Logged out successfully.\n";
        }

        else
        {

            string command_to_send = cmd;

            if (tokens[0] == "login" && tokens.size() == 3)
            {

                command_to_send += " " + my_arg;
            }

            command_to_send += "\n";

            if (send(sockfd, command_to_send.c_str(), command_to_send.size(), 0) < 0)
            {
                perror("[client] send");
                close(sockfd);
                cerr << "[client] Attempting failover...\n";
                sockfd = connect_with_failover(trackers);
                if (sockfd < 0)
                    break;
                continue;
            }
        }

        char buffer[8192];
        int n = recv(sockfd, buffer, sizeof(buffer) - 1, 0);
        if (n <= 0)
        {
            cerr << "[client] Tracker disconnected. Trying failover...\n";
            close(sockfd);
            sockfd = connect_with_failover(trackers);
            if (sockfd < 0)
                break;
            continue;
        }
        buffer[n] = '\0';
        string tracker_reply(buffer, n);
        cout << "Tracker: " << tracker_reply << "\n";

        if (tokens[0] == "login" && tracker_reply.find("Login successful") != string::npos)
        {
            current_user = tokens[1];
            current_password = tokens[2];
        }
        if (tokens[0] == "logout" && tracker_reply.find("Logout successful") != string::npos)
        {
            current_user.clear();
            current_password.clear();
        }
    }

    close(sockfd);
    cout << "Client exiting\n";
    return 0;
}
