CXX = g++
CXXFLAGS = -Wall -pthread -std=c++11

TARGET = client
OBJS = client.o ../common/sha1.o

all: $(TARGET)

# final link step
$(TARGET): $(OBJS)
	$(CXX) $(CXXFLAGS) -o $@ $(OBJS)

# compile objects
client.o: client.cpp ../common/protocol.h
	$(CXX) $(CXXFLAGS) -c client.cpp -o client.o

../common/sha1.o: ../common/sha1.cpp ../common/sha1.h
	$(CXX) $(CXXFLAGS) -c ../common/sha1.cpp -o ../common/sha1.o

clean:
	rm -f *.o $(TARGET) ../common/sha1.o
