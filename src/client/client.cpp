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
    bool finished;

    DownloadStatus(string g, string f, string d, size_t t)
        : groupid(std::move(g)), filename(std::move(f)),
          dest_path(std::move(d)), total_pieces(t),
          completed_pieces(0), finished(false) {}
};

map<string, vector<shared_ptr<DownloadStatus>>> user_downloads;
string current_user = "";
mutex downloads_mtx;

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

            // for testing only
            //    auto start = chrono::steady_clock::now();
            //
            if (tokens.size() != 4)
            {
                cout << "Usage: download_file <groupid> <filename> <destination_path>\n";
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

            string reply;
            char buf[4096];
            while (true)
            {
                int n = recv(sockfd, buf, sizeof(buf) - 1, 0);
                if (n <= 0)
                    break; // connection closed or error
                buf[n] = '\0';
                reply += buf;
                // stop once we've seen the SEEDERS line
                if (reply.find("SEEDERS") != string::npos)
                    break;
            }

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

            int total_pieces = (filesize + (protocol::PIECE_SIZE - 1)) / protocol::PIECE_SIZE;
            int fd = open(dest_path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0666);
            if (fd < 0)
            {
                perror("open dest");
                continue;
            }

            cout << "Downloading " << filename << " (" << filesize << " bytes) using "
                 << seeders.size() << " seeder(s)\n";

            if (current_user.empty())
            {
                cout << "Error: You must be logged in to download a file.\n";
                close(fd);
                continue;
            }

            auto dl = make_shared<DownloadStatus>(groupid, filename, dest_path, total_pieces);
            {
                lock_guard<mutex> lock(downloads_mtx);
                user_downloads[current_user].push_back(dl);
            }

            std::atomic<int> next_piece(0);
            std::mutex cout_mutex;

            auto worker = [&](int tid)
            {
                while (true)
                {
                    int i = next_piece.fetch_add(1);
                    if (i >= total_pieces)
                        break;

                    const int MAX_ATTEMPTS = 4;
                    int attempt = 0;
                    bool ok = false;
                    while (attempt < MAX_ATTEMPTS && !ok)
                    {
                        int seeder_idx = (i + attempt) % seeders.size();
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
                        if (i < piece_hashes.size() && h != piece_hashes[i])
                        {
                            {
                                std::lock_guard<std::mutex> lock(cout_mutex);
                                cout << "Thread " << tid << ": Hash mismatch on piece " << i << ". Retrying." << endl;
                            }
                            attempt++;
                            this_thread::sleep_for(chrono::milliseconds(100 * attempt));
                            continue;
                        }

                        if (pwrite(fd, piece.data(), piece.size(), (off_t)i * protocol::PIECE_SIZE) < 0)
                        {
                            perror("pwrite");
                            attempt++;
                            this_thread::sleep_for(chrono::milliseconds(100 * attempt));
                            continue;
                        }

                        {
                            std::lock_guard<std::mutex> lock(cout_mutex);
                            cout << "Thread " << tid << ": Piece " << i + 1 << "/" << total_pieces << " OK\n";
                        }

                        dl->completed_pieces++;
                        ok = true;
                    }

                    if (!ok)
                    {
                        std::lock_guard<std::mutex> lock(cout_mutex);
                        cout << "Thread " << tid << ": Failed to download piece " << i << " after retries\n";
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
            {
                threads.emplace_back(worker, t);
            }
            for (auto &th : threads)
                th.join();

            close(fd);

            string finalhash = sha1_hex_file(dest_path);
            if (finalhash == filehash)
            {
                cout << "Download complete, verified SHA1: " << finalhash << endl;
                {
                    lock_guard<mutex> lock(downloads_mtx);
                    dl->finished = true;
                }

                cout << "Download complete. Registering as a new seeder..." << endl;

                // Without this, the tracker would list us as a seeder for
                // `filename` but our own listener would refuse every
                // REQUEST_PIECE for it: file_paths only knows the file
                // under `filename`, not the dest_path it was actually
                // downloaded to.
                {
                    lock_guard<mutex> lock(file_paths_mtx);
                    file_paths[filename] = dest_path;
                }

                size_t new_filesize = 0;
                vector<string> new_piece_hashes = compute_piece_hashes(dest_path, new_filesize);
                string new_full_hash = sha1_hex_file(dest_path);

                if (!new_full_hash.empty())
                {

                    string auto_upload_cmd = "upload_file " + groupid + " " + filename + " " + to_string(new_filesize) + " " + new_full_hash;
                    for (const auto &h : new_piece_hashes)
                    {
                        auto_upload_cmd += " " + h;
                    }
                    auto_upload_cmd += "\n";

                    if (send(sockfd, auto_upload_cmd.c_str(), auto_upload_cmd.size(), 0) < 0)
                    {
                        perror("[client] auto-upload send failed");
                    }
                    else
                    {

                        char temp_buf[2048];
                        int n_temp = recv(sockfd, temp_buf, sizeof(temp_buf) - 1, 0);
                        if (n_temp > 0)
                        {
                            temp_buf[n_temp] = '\0';
                            cout << "Tracker confirmation: " << string(temp_buf, n_temp);
                        }
                    }
                }
                else
                {
                    cout << "Could not hash the downloaded file to register as seeder." << endl;
                }
            }
            else
            {
                cout << "Download finished but hash mismatch! Expected " << filehash
                     << " got " << finalhash << endl;
            }
            // for testing only
            /* auto end = chrono::steady_clock::now();
        double elapsed_s = chrono::duration_cast<chrono::milliseconds>(end - start).count() / 1000.0;

        // compute throughput (MB/s)
        double throughput = (filesize / (1024.0 * 1024.0)) / elapsed_s;

        cout << "Download finished in " << elapsed_s << " seconds" << endl;
        cout << "Throughput: " << throughput << " MB/s" << endl;*/
            //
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
                        cout << "[" << (dl->finished ? "C" : "D") << "] "
                             << "[" << dl->groupid << "] "
                             << dl->filename << " "
                             << completed << "/" << dl->total_pieces << " pieces "
                             << (dl->finished ? "(Completed)" : "(In Progress)")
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
        }
        if (tokens[0] == "logout" && tracker_reply.find("Logout successful") != string::npos)
        {
            current_user.clear();
        }
    }

    close(sockfd);
    cout << "Client exiting\n";
    return 0;
}
