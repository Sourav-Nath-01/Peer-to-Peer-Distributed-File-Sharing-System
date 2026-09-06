CXX = g++
CXXFLAGS = -Wall -pthread -std=c++11

SRCS = tracker.cpp
OBJS = $(SRCS:.cpp=.o)
TARGET = tracker

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CXX) $(CXXFLAGS) -o $@ $(OBJS)

%.o: %.cpp
	$(CXX) $(CXXFLAGS) -c $< -o $@

clean:
	rm -f $(OBJS) $(TARGET)
