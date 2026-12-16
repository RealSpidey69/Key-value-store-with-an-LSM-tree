CXX ?= g++
CXXFLAGS ?= -O2
FLAGS = -std=c++17 -Wall -Wextra -Wpedantic -pthread -isystem vendor
SOURCES = src/main.cpp src/lsm.hpp src/storage.hpp vendor/httplib.h

all: build/kv

build:
	mkdir -p build

build/kv: $(SOURCES) | build
	$(CXX) $(FLAGS) $(CXXFLAGS) src/main.cpp -o $@

build/kv-crash-test: $(SOURCES) | build
	$(CXX) $(FLAGS) $(CXXFLAGS) -DLSM_TEST_CRASH src/main.cpp -o $@

test: build/kv build/kv-crash-test
	python3 tests/integration.py

.PHONY: all test
