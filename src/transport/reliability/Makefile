# Build:  make          (builds the library objects + tests)
# Run:    make test
CXX      ?= g++
CXXFLAGS ?= -std=c++17 -Wall -Wextra -Wpedantic -O2 -pthread -Iinclude
SRC      := $(wildcard src/*.cpp)
OBJ      := $(patsubst src/%.cpp,build/%.o,$(SRC))

all: build/test_reliability

build/%.o: src/%.cpp $(wildcard include/*.hpp)
	@mkdir -p build
	$(CXX) $(CXXFLAGS) -c $< -o $@

build/test_reliability: tests/test_reliability.cpp $(OBJ) $(wildcard include/*.hpp)
	$(CXX) $(CXXFLAGS) tests/test_reliability.cpp $(OBJ) -o $@

test: build/test_reliability
	./build/test_reliability

clean:
	rm -rf build

.PHONY: all test clean
