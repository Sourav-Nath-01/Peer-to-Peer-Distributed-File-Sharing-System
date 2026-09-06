# Builds the client.
#   make        - build ./client
#   make clean  - remove build artifacts

CXX      = g++
CXXFLAGS = -std=c++17 -Wall -Wextra -O2 -pthread
TARGET   = client

# Client sources plus the SHA1 and protocol helpers shared with the tracker.
OBJS = main.o tracker_conn.o peer.o download.o ../common/sha1.o ../common/protocol.o

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CXX) $(CXXFLAGS) -o $@ $(OBJS)

main.o: main.cpp client.h ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c main.cpp -o main.o

tracker_conn.o: tracker_conn.cpp client.h ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c tracker_conn.cpp -o tracker_conn.o

peer.o: peer.cpp client.h ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c peer.cpp -o peer.o

download.o: download.cpp client.h ../common/protocol.h ../common/sha1.h
	$(CXX) $(CXXFLAGS) -c download.cpp -o download.o

../common/sha1.o: ../common/sha1.cpp ../common/sha1.h
	$(CXX) $(CXXFLAGS) -c ../common/sha1.cpp -o ../common/sha1.o

../common/protocol.o: ../common/protocol.cpp ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c ../common/protocol.cpp -o ../common/protocol.o

clean:
	rm -f $(OBJS) $(TARGET)

.PHONY: all clean
