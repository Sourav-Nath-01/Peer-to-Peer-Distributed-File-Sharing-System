#ifndef TRACKER_H
#define TRACKER_H

#include <string>
#include <unordered_map>
#include <map>
#include <unordered_set>
#include <mutex>
#include <vector>
using namespace std;
struct User {
    // PBKDF2-HMAC-SHA1 encoded hash (see common/crypto.h), never the
    // plaintext password. create_user/login are the only places that
    // ever see the plaintext.
    string password;
    bool logged_in;
};

struct Group {
    string owner;
    unordered_set<string> members;
    unordered_set<string> requests;
};
struct FileInfo {
    string filename;
    string filepath;  
    string file_hash;                 
    size_t filesize;
    vector<string> piece_hashes;  
    unordered_set<string> seeders;
};
class Tracker {
public:
    unordered_map<string, User> users;
    unordered_map<string, Group> groups;
    map<string,map<string, FileInfo>> group_files;
    mutex mtx;
    std::unordered_map<std::string, std::pair<std::string,int>> user_addr;  

    // For synchronization
    string peer_ip;
    int peer_port;
};
extern Tracker tracker;

#endif
