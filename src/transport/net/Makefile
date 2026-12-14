# Makefile for the portable UDP wrapper (POSIX).
#   make test                       run the test suite (thread-safe + simulation)
#   make test THREAD_SAFE=0         single-threaded build, no pthread
#   make test SIMULATION=0          compile out the loss/latency hooks
#   make sanitize                   AddressSanitizer + UBSan run
#   make tsan                       ThreadSanitizer run
#   make example                    build and run the integration example (single + threads)
#   make windows                    cross-compile for Windows with MinGW (x86_64-w64-mingw32-gcc)
CC        ?= cc
THREAD_SAFE ?= 1
SIMULATION  ?= 1
MAX_DATAGRAM ?= 1432
CFLAGS    ?= -std=c99 -O2
WARN      := -Wall -Wextra -Wpedantic
DEFS      := -DUDP_WRAPPER_THREAD_SAFE=$(THREAD_SAFE) -DUDP_WRAPPER_SIMULATION=$(SIMULATION) -DUDP_WRAPPER_MAX_DATAGRAM=$(MAX_DATAGRAM)
INC       := -Iinclude
LIBS      := -lm
ifeq ($(THREAD_SAFE),1)
  LDTHREAD := -pthread
endif
SRC       := src/udp_wrapper.c
TEST      := tests/test_udp_wrapper.c
BUILD     := build/ts$(THREAD_SAFE)_sim$(SIMULATION)_d$(MAX_DATAGRAM)

all: $(BUILD)/libudp_wrapper.a

$(BUILD):
	@mkdir -p $(BUILD)

$(BUILD)/udp_wrapper.o: $(SRC) include/udp_wrapper.h | $(BUILD)
	$(CC) $(CFLAGS) $(WARN) $(DEFS) $(INC) -c $(SRC) -o $@

$(BUILD)/libudp_wrapper.a: $(BUILD)/udp_wrapper.o
	ar rcs $@ $<

$(BUILD)/test_udp_wrapper: $(SRC) $(TEST) include/udp_wrapper.h | $(BUILD)
	$(CC) $(CFLAGS) $(WARN) $(DEFS) $(INC) $(SRC) $(TEST) -o $@ $(LDTHREAD) $(LIBS)

test: $(BUILD)/test_udp_wrapper
	./$(BUILD)/test_udp_wrapper

sanitize: | $(BUILD)
	$(CC) -std=c99 -g -O1 -fsanitize=address,undefined -fno-sanitize-recover=all $(WARN) $(DEFS) $(INC) \
	    $(SRC) $(TEST) -o $(BUILD)/test_asan $(LDTHREAD) $(LIBS)
	./$(BUILD)/test_asan

tsan: | $(BUILD)
	$(CC) -std=c99 -g -O1 -fsanitize=thread $(WARN) $(DEFS) $(INC) $(SRC) $(TEST) -o $(BUILD)/test_tsan -pthread $(LIBS)
	./$(BUILD)/test_tsan

windows: | $(BUILD)
	x86_64-w64-mingw32-gcc -std=c99 -O2 $(WARN) $(DEFS) $(INC) -c $(SRC) -o $(BUILD)/udp_wrapper_win.o
	x86_64-w64-mingw32-gcc -std=c99 -O2 $(WARN) $(DEFS) $(INC) $(SRC) $(TEST) -o $(BUILD)/test_udp_wrapper.exe -lws2_32

example: | $(BUILD)
	$(CC) $(CFLAGS) $(WARN) $(DEFS) $(INC) src/udp_wrapper.c examples/integration_example.c -o $(BUILD)/integration_example $(LDTHREAD) $(LIBS)
	./$(BUILD)/integration_example single
	./$(BUILD)/integration_example threads

clean:
	rm -rf build

.PHONY: all test sanitize tsan windows example clean
