# Builds the tracker server.
#   make        - build ./tracker
#   make clean  - remove build artifacts

CXX      = g++
CXXFLAGS = -std=c++17 -Wall -Wextra -O2 -pthread
TARGET   = tracker

# Tracker sources plus the protocol helpers shared with the client.
OBJS = main.o state.o sync.o ../common/protocol.o

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CXX) $(CXXFLAGS) -o $@ $(OBJS)

main.o: main.cpp tracker.h ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c main.cpp -o main.o

state.o: state.cpp tracker.h ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c state.cpp -o state.o

sync.o: sync.cpp tracker.h ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c sync.cpp -o sync.o

../common/protocol.o: ../common/protocol.cpp ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c ../common/protocol.cpp -o ../common/protocol.o

clean:
	rm -f $(OBJS) $(TARGET)

.PHONY: all clean
