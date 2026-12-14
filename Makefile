CXX ?= g++
CC ?= gcc
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
CFLAGS ?= -std=c11 -O2 -Wall -Wextra
BUILD := build
INCLUDES := -Isrc -Isrc/chat -Isrc/storage -Isrc/transport/net/include -Isrc/transport/reliability/include

RELIABILITY_SRC := $(wildcard src/transport/reliability/src/*.cpp)
APP_CPP := src/app.cpp $(wildcard src/membership/*.cpp) $(wildcard src/chat/*.cpp) \
	$(wildcard src/storage/*.cpp) $(RELIABILITY_SRC)

.PHONY: all clean test test-unit test-udp live-test
all: $(BUILD)/p2p_node

$(BUILD):
	mkdir -p $@

$(BUILD)/udp_wrapper.o: src/transport/net/src/udp_wrapper.c | $(BUILD)
	$(CC) $(CFLAGS) -Isrc/transport/net/include -c $< -o $@

$(BUILD)/p2p_node: $(APP_CPP) $(BUILD)/udp_wrapper.o
	$(CXX) $(CXXFLAGS) $(INCLUDES) $(APP_CPP) $(BUILD)/udp_wrapper.o -o $@

$(BUILD)/test_reliability: src/transport/reliability/tests/test_reliability.cpp $(RELIABILITY_SRC) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $^ -o $@

$(BUILD)/test_storage: tests/test_file_chunker.cpp src/storage/file_chunker.cpp src/storage/chunk_location_map.cpp src/transport/reliability/src/auth.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $^ -o $@

$(BUILD)/test_replication: tests/test_p2p57_replication.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $< -o $@

$(BUILD)/test_chat: tests/test_chat.cpp src/chat/chat.cpp src/chat/console.cpp $(RELIABILITY_SRC) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $^ -o $@

$(BUILD)/test_file_module: tests/test_file_module.cpp src/storage/file_module.cpp src/storage/file_catalog.cpp \
	src/storage/file_chunker.cpp src/storage/chunk_location_map.cpp $(RELIABILITY_SRC) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $^ -o $@

$(BUILD)/test_membership: tests/test_membership_churn.cpp src/membership/membership.cpp src/transport/reliability/src/crc16.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $^ -o $@

$(BUILD)/test_heartbeat: tests/test_heartbeat.cpp src/membership/heartbeat_manager.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $^ -o $@

$(BUILD)/test_storage_sync: tests/test_p2p85_join_leave_replication.cpp src/membership/membership.cpp \
	src/storage/storage_sync_handler.cpp src/storage/chunk_store.cpp \
	src/transport/reliability/src/crc16.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $^ -o $@

$(BUILD)/run_tests: tests/run_tests.cpp | $(BUILD)
	$(CXX) $(CXXFLAGS) $< -o $@

test-unit: $(BUILD)/test_reliability $(BUILD)/test_storage $(BUILD)/test_replication $(BUILD)/test_chat $(BUILD)/test_file_module \
	$(BUILD)/test_membership $(BUILD)/test_heartbeat $(BUILD)/test_storage_sync
	$(BUILD)/test_reliability
	$(BUILD)/test_storage
	$(BUILD)/test_replication
	$(BUILD)/test_chat
	$(BUILD)/test_file_module
	$(BUILD)/test_membership
	$(BUILD)/test_heartbeat
	$(BUILD)/test_storage_sync

test-udp:
	$(MAKE) -C src/transport/net test

test: all $(BUILD)/run_tests test-unit test-udp
	$(BUILD)/run_tests

live-test: all
	python3 tests/live_multinode.py

clean:
	rm -rf $(BUILD)
	$(MAKE) -C src/transport/net clean
	$(MAKE) -C src/transport/reliability clean
