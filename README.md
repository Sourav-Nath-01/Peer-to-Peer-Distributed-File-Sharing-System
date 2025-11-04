# AOS Assignment 3  
--------------------
**Peer-to-Peer Distributed File Sharing System**  
----------------------------------------------------
NAME: Sourav Nath
ROLL: 2025201054
PROGRAMME: M.TECH in CSE

## 📌 Overview  
===============
This project implements a **BitTorrent-style peer-to-peer file sharing system** with a **synchronized dual-tracker setup**. Clients can:  
- Create/join groups,  
- Upload files (register metadata with tracker),  
- Download files in parallel chunks from multiple peers,  
- Automatically become seeders after successful downloads.  

The tracker manages metadata, synchronizes across replicas, and coordinates peers.  

---

## ⚙️ Implementation Details  
=============================
### 🔹 Connection Handling
----------------------------  
- The **tracker** is a **multi-threaded server** using a **thread-per-client model**.  
- The main thread listens for new connections, and a new thread is spawned per client.  
- **Concurrency management**: mutex locks ensure thread safety.  
- This isolates each client, so one slow/unresponsive client does not block others.  

---

### 🔹 Metadata Organization  
================================
- Metadata (users, groups, seeders, file info) is stored **in-memory** for fast access.  
- **map** → users and groups (`O(log N)` operations).  
- **set** → group members, join requests, seeders (ensures uniqueness).  
- **mutex** → ensures thread-safe operations on shared structures.  

---

### 🔹 Tracker Synchronization  
=================================
Two trackers are kept consistent via:  
1. **Event-driven sync** → Whenever a state change occurs (`create_user`, `join_group`, `upload_file`), the tracker sends a `SYNC` message to its peer.  
2. **Periodic full sync** → Trackers periodically exchange their entire state to reconcile any missed updates (ensures eventual consistency).  

This design makes the system resilient against tracker crashes and network failures.  

---

### 🔹 File Sharing Features  
================================
✅ **Parallel Downloads**  
==========================
- Files are split into **512 KB chunks**.  
- Clients spawn a **thread pool** (up to 16 threads).  
- Each thread fetches a different chunk in parallel.  
- Multiple seeders can serve the same file simultaneously.  

✅ **SHA1 Integrity Verification**
===================================  
- Each chunk is hashed using **SHA1** (`sha1.cpp`).  
- During download, chunks are verified against tracker’s piece-hash list.  
- After download, the **entire file SHA1** is verified before accepting the file.  

✅ **Seeder Registration**  
=============================
- After a client finishes downloading and verifying a file, it **automatically registers as a new seeder**.  
- This increases file availability for other peers.  

---

## 📝 Supported Commands  
===========================
### User & Group Management
============================  
- `create_user <user_id> <password>`  
- `login <user_id> <password>`  
- `logout`  
- `create_group <group_id>`  
- `join_group <group_id>`  
- `leave_group <group_id>`  
- `list_groups`  
- `list_requests <group_id>`  
- `accept_request <group_id> <user_id>`  
- `quit`  

### File Sharing  
====================
- `upload_file <group_id> <file_path>` → Register file metadata (size, piece hashes, full SHA1) with tracker.  
- `download_file <group_id> <filename> <dest_path>` → Download file in parallel from seeders, verify, and auto-register as seeder.  
- `show_downloads` → Show active and completed downloads.  
- `stop_share <group_id> <filename>` → Stop seeding a file.  

---

## 🛠️ Compilation  
=====================
The project uses **Makefiles** for easy compilation.  

### Build the Tracker  
---------------------
cd tracker
make

### Build the Client
----------------------
cd client
make

### Clean build files:
-----------------------
make clean


### Running the System
-----------------------
1. Start Trackers
You need two trackers running in separate terminals:
# Terminal 1
cd tracker
./tracker tracker_info.txt 1

# Terminal 2
cd tracker
./tracker tracker_info.txt 2
# Start a Client
cd client
./client <client_ip:port> tracker_info.txt

EX:
./client 127.0.0.1:6065 tracker_info.txt


# Example Workflow
=======================
> create_user user1 pass1
Tracker: User created successfully

> login user1 pass1
Tracker: Login successful

> create_group g1
Tracker: Group created

> upload_file g1 sample_100MB.bin
Tracker confirmation: File uploaded successfully

> download_file g1 sample_100MB.bin ../downloads/out.bin
Downloading sample_100MB.bin (104857600 bytes) using 2 seeder(s)
Thread 0: Piece 1/200 OK
Thread 1: Piece 2/200 OK
...
Download finished in 7.15 seconds, Throughput = 13.9 MB/s
Download complete, verified SHA1: 91c8af603e8cec6913e846bd82f43e78f002551f
Download complete. Registering as a new seeder...
Tracker confirmation: File uploaded successfully

📊 Performance Highlights
===========================
    • Parallelism: Threads download different chunks simultaneously.
    • Scalability: Adding more seeders improves throughput almost linearly.
    • Fault Tolerance: Tracker sync ensures state is preserved across replicas.
    • Integrity: SHA1 ensures downloaded files are not corrupted.

⚠️ Limitations
===============
    • Metadata stored only in memory (not persisted).
    • Tracker is still a central coordination point (though replicated).
    • Chunk scheduling uses round-robin (not as optimized as BitTorrent’s rarest-first).
    • No resume support for interrupted downloads.
