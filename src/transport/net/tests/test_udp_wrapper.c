/**
 * @file test_udp_wrapper.c
 * @brief Tests for the UDP wrapper: real loopback sockets, timeouts, error codes, simulation hooks, threads.
 *
 * Every test says what it sets up and what it expects. Build and run with `make test` (see README.md).
 * Timing checks use generous bounds so they do not fail on a loaded machine.
 */
#if !defined(_WIN32)
#define _POSIX_C_SOURCE 200809L
#endif
#include "udp_wrapper.h"

#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#  include <windows.h>
#else
#  include <pthread.h>
#  include <time.h>
#endif

/* ---------------------------------------------------------------- tiny framework */
static int g_checks = 0;
static int g_failures = 0;

#define CHECK(cond) do { g_checks++; if (!(cond)) { g_failures++; \
    printf("      CHECK FAILED (line %d): %s\n", __LINE__, #cond); } } while (0)
#define CHECK_ST(expr, want) do { udp_status_t got_ = (expr); g_checks++; if (got_ != (want)) { g_failures++; \
    printf("      CHECK FAILED (line %d): %s -> %s, wanted %s\n", __LINE__, #expr, udp_status_string(got_), \
           udp_status_string(want)); } } while (0)
#define CHECK_U64(a, b) do { unsigned long long va_ = (unsigned long long)(a), vb_ = (unsigned long long)(b); g_checks++; \
    if (va_ != vb_) { g_failures++; printf("      CHECK FAILED (line %d): %s == %s  (%llu vs %llu)\n", __LINE__, #a, #b, va_, vb_); } } while (0)

static void sleep_ms(int ms) {
#ifdef _WIN32
    Sleep((DWORD)ms);
#else
    struct timespec ts; ts.tv_sec = ms / 1000; ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
#endif
}

/* two bound sockets on 127.0.0.1 with OS-chosen ports; ea / eb are the endpoints to send TO */
static void make_pair(udp_socket_t** a, udp_socket_t** b, udp_endpoint_t* ea, udp_endpoint_t* eb) {
    udp_endpoint_t local;
    udp_endpoint_from_string(&local, "127.0.0.1", 0);
    udp_socket_create(a, UDP_IPV4); udp_socket_create(b, UDP_IPV4);
    udp_socket_bind(*a, &local); udp_socket_bind(*b, &local);
    udp_socket_get_local_endpoint(*a, ea); udp_socket_get_local_endpoint(*b, eb);
    udp_set_buffer_sizes(*a, 4u << 20, 0); udp_set_buffer_sizes(*b, 4u << 20, 0);
}

/* ---------------------------------------------------------------- portable threads and atomics */
#if UDP_WRAPPER_THREAD_SAFE
typedef void (*thread_fn)(void*);
#ifdef _WIN32
typedef HANDLE thread_t;
typedef struct { thread_fn fn; void* arg; } thread_start_t;
static DWORD WINAPI thread_tramp(LPVOID p) { thread_start_t t = *(thread_start_t*)p; free(p); t.fn(t.arg); return 0; }
static thread_t thread_spawn(thread_fn fn, void* arg) {
    thread_start_t* t = (thread_start_t*)malloc(sizeof(*t)); t->fn = fn; t->arg = arg;
    return CreateThread(NULL, 0, thread_tramp, t, 0, NULL);
}
static void thread_join(thread_t t) { WaitForSingleObject(t, INFINITE); CloseHandle(t); }
static long atomic_get(volatile long* p) { return InterlockedCompareExchange((volatile LONG*)p, 0, 0); }
static void atomic_set(volatile long* p, long v) { InterlockedExchange((volatile LONG*)p, v); }
#else
typedef pthread_t thread_t;
typedef struct { thread_fn fn; void* arg; } thread_start_t;
static void* thread_tramp(void* p) { thread_start_t t = *(thread_start_t*)p; free(p); t.fn(t.arg); return NULL; }
static thread_t thread_spawn(thread_fn fn, void* arg) {
    thread_t th; thread_start_t* t = (thread_start_t*)malloc(sizeof(*t)); t->fn = fn; t->arg = arg;
    pthread_create(&th, NULL, thread_tramp, t); return th;
}
static void thread_join(thread_t t) { pthread_join(t, NULL); }
static long atomic_get(volatile long* p) { return __atomic_load_n(p, __ATOMIC_SEQ_CST); }
static void atomic_set(volatile long* p, long v) { __atomic_store_n(p, v, __ATOMIC_SEQ_CST); }
#endif

#endif /* UDP_WRAPPER_THREAD_SAFE */

/* ================================================================ lifecycle */
static void test_startup_cleanup_refcount(void) {
    /* Initial: no startup yet. Expected: create refused; startup is reference counted; after the last cleanup create is refused again. */
    udp_socket_t* s = NULL;
    CHECK_ST(udp_socket_create(&s, UDP_IPV4), UDP_ERR_NOT_INITIALIZED); CHECK(s == NULL);
    CHECK_ST(udp_startup(), UDP_OK); CHECK_ST(udp_startup(), UDP_OK);
    udp_cleanup();                                                       /* one reference left */
    CHECK_ST(udp_socket_create(&s, UDP_IPV4), UDP_OK); CHECK(s != NULL);
    udp_socket_destroy(s);
    udp_cleanup();                                                       /* last reference released */
    CHECK_ST(udp_socket_create(&s, UDP_IPV4), UDP_ERR_NOT_INITIALIZED);
    udp_cleanup();                                                       /* extra cleanup must be harmless */
    CHECK_ST(udp_startup(), UDP_OK);                                     /* the rest of the suite runs initialised */
}

static void test_invalid_arguments(void) {
    udp_socket_t *a, *b; udp_endpoint_t ea, eb, v6;
    uint8_t buf[16]; size_t n = 99;
    CHECK_ST(udp_socket_create(NULL, UDP_IPV4), UDP_ERR_INVALID_ARG);
    { udp_socket_t* s = NULL; CHECK_ST(udp_socket_create(&s, (udp_family_t)5), UDP_ERR_INVALID_ARG); }
    make_pair(&a, &b, &ea, &eb);
    CHECK_ST(udp_send_to(NULL, buf, 4, &eb, NULL), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_send_to(a, NULL, 4, &eb, NULL), UDP_ERR_INVALID_ARG);          /* NULL data with length */
    CHECK_ST(udp_send_to(a, buf, 4, NULL, NULL), UDP_ERR_INVALID_ARG);
    udp_endpoint_from_string(&v6, "::1", 5000);
    CHECK_ST(udp_send_to(a, buf, 4, &v6, NULL), UDP_ERR_INVALID_ARG);            /* IPv6 destination on an IPv4 socket */
    CHECK_ST(udp_recv_timeout(a, NULL, 16, &n, NULL, 0), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_recv_timeout(a, buf, 0, &n, NULL, 0), UDP_ERR_INVALID_ARG);     /* zero-size buffer */
    CHECK_ST(udp_recv_timeout(a, buf, 16, NULL, NULL, 0), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_recv_from(NULL, buf, 16, &n, NULL), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_socket_bind(NULL, &ea), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_set_nonblocking(NULL, 1), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_set_max_datagram(a, 0), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_set_max_datagram(a, 70000), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_socket_get_stats(a, NULL), UDP_ERR_INVALID_ARG);
    udp_socket_destroy(NULL);                                                     /* must be a harmless no-op */
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_bind_conflict_and_last_error(void) {
    /* Two sockets on the same port without reuse: the second bind must report UDP_ERR_ADDR_IN_USE. */
    udp_socket_t *a, *b, *c; udp_endpoint_t ea, eb, local;
    make_pair(&a, &b, &ea, &eb);
    CHECK_ST(udp_socket_create(&c, UDP_IPV4), UDP_OK);
    udp_endpoint_from_string(&local, "127.0.0.1", ea.port);
    CHECK_ST(udp_socket_bind(c, &local), UDP_ERR_ADDR_IN_USE);
    CHECK(udp_socket_last_os_error(c) != 0);                                     /* raw OS code kept for logging only */
    udp_socket_destroy(a); udp_socket_destroy(b); udp_socket_destroy(c);
}

/* ================================================================ endpoints */
static void test_endpoints(void) {
    udp_endpoint_t e, f, g; uint32_t ip = 0; uint16_t port = 0; char text[UDP_ENDPOINT_STRING_MAX];
    CHECK_ST(udp_endpoint_from_string(&e, "192.168.1.5", 8080), UDP_OK);
    CHECK_ST(udp_endpoint_to_ipv4(&e, &ip, &port), UDP_OK); CHECK_U64(ip, 0xC0A80105u); CHECK_U64(port, 8080);
    CHECK(strcmp(udp_endpoint_format(&e, text, sizeof(text)), "192.168.1.5:8080") == 0);
    CHECK_ST(udp_endpoint_from_string(&f, "localhost", 9), UDP_OK);
    CHECK_ST(udp_endpoint_from_ipv4(&g, 0x7F000001u, 9), UDP_OK);
    CHECK(udp_endpoint_equal(&f, &g));
    g.port = 10; CHECK(!udp_endpoint_equal(&f, &g));
    CHECK(!udp_endpoint_equal(&f, NULL));
    CHECK_ST(udp_endpoint_from_string(&e, "999.1.1.1", 1), UDP_ERR_ADDRESS);
    CHECK_ST(udp_endpoint_from_string(&e, "", 1), UDP_ERR_ADDRESS);
    CHECK_ST(udp_endpoint_from_string(&e, "not-an-ip", 1), UDP_ERR_ADDRESS);
    CHECK_ST(udp_endpoint_from_string(&e, NULL, 1), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_endpoint_from_string(NULL, "1.2.3.4", 1), UDP_ERR_INVALID_ARG);
    CHECK_ST(udp_endpoint_from_string(&e, "::1", 5), UDP_OK);                     /* IPv6 parse and format need no IPv6 network */
    CHECK(strcmp(udp_endpoint_format(&e, text, sizeof(text)), "[::1]:5") == 0);
    CHECK_ST(udp_endpoint_to_ipv4(&e, &ip, &port), UDP_ERR_ADDRESS);
    CHECK_ST(udp_endpoint_from_string(&f, "0.0.0.1", 5), UDP_OK); CHECK(!udp_endpoint_equal(&e, &f));
    CHECK_ST(udp_endpoint_broadcast(&e, 7), UDP_OK);
    CHECK(strcmp(udp_endpoint_format(&e, text, sizeof(text)), "255.255.255.255:7") == 0);
    CHECK_ST(udp_endpoint_any(&e, UDP_IPV4, 0), UDP_OK);
    CHECK(strcmp(udp_endpoint_format(&e, text, sizeof(text)), "0.0.0.0:0") == 0);
    { char tiny[4]; udp_endpoint_from_string(&e, "10.0.0.1", 80); udp_endpoint_format(&e, tiny, sizeof(tiny)); CHECK(strlen(tiny) < sizeof(tiny)); }
}

/* ================================================================ byte order and packet building */
static void test_byte_order_and_writer_reader(void) {
    uint32_t net32 = udp_hton32(0x01020304u); uint8_t raw[4]; uint8_t guard[16 + 4]; udp_writer_t w; udp_reader_t r;
    uint8_t b8 = 0; uint16_t b16 = 0; uint32_t b32 = 0; uint64_t b64 = 0; uint8_t blob[3] = {0, 0, 0};
    memcpy(raw, &net32, 4);
    CHECK(raw[0] == 1 && raw[1] == 2 && raw[2] == 3 && raw[3] == 4);              /* memory holds big-endian bytes */
    CHECK_U64(udp_ntoh16(udp_hton16(0xBEEF)), 0xBEEF);
    CHECK_U64(udp_ntoh32(udp_hton32(0xDEADBEEFu)), 0xDEADBEEFu);
    CHECK_U64(udp_ntoh64(udp_hton64(0x0102030405060708ULL)), 0x0102030405060708ULL);

    memset(guard, 0xAA, sizeof(guard));                                           /* the last 4 bytes are a guard: must stay 0xAA */
    udp_writer_init(&w, guard, 16);
    CHECK(udp_write_u8(&w, 0x12)); CHECK(udp_write_u16(&w, 0x3456)); CHECK(udp_write_u32(&w, 0x789ABCDEu));
    CHECK(udp_write_u64(&w, 0x0102030405060708ULL)); CHECK_U64(w.length, 15);
    CHECK(guard[0] == 0x12 && guard[1] == 0x34 && guard[2] == 0x56 && guard[3] == 0x78 && guard[6] == 0xDE);
    CHECK(guard[7] == 0x01 && guard[14] == 0x08);
    CHECK(udp_write_u16_at(&w, 1, 0xCAFE)); CHECK(guard[1] == 0xCA && guard[2] == 0xFE);
    CHECK(!udp_write_u16_at(&w, 14, 1));                                          /* would run past the written length */
    CHECK(!udp_write_u16(&w, 1)); CHECK(w.overflow); CHECK_U64(w.length, 15);     /* overflow: nothing written */
    CHECK(guard[16] == 0xAA && guard[17] == 0xAA && guard[18] == 0xAA && guard[19] == 0xAA);
    CHECK(!udp_writer_ok(&w, NULL)); CHECK(!udp_write_u8(&w, 1));                 /* sticky overflow */
    udp_writer_init(&w, guard, 16);
    CHECK(udp_write_bytes(&w, NULL, 0)); CHECK(!udp_write_bytes(&w, NULL, 1)); CHECK(w.overflow);
    { udp_writer_t big; static uint8_t huge[2000]; udp_writer_init(&big, huge, sizeof(huge)); CHECK(udp_write_bytes(&big, huge, 1433));
      CHECK(!udp_writer_ok(&big, NULL)); }                                        /* longer than a legal datagram */
    udp_writer_init(&w, NULL, 10); CHECK(!udp_write_u8(&w, 1));

    udp_reader_init(&r, guard, 15);                                               /* reads back what was written above */
    udp_writer_init(&w, guard, 16);
    udp_write_u8(&w, 0x12); udp_write_u16(&w, 0x3456); udp_write_u32(&w, 0x789ABCDEu); udp_write_u64(&w, 0x0102030405060708ULL);
    udp_write_bytes(&w, "xyz", 1);
    udp_reader_init(&r, guard, w.length);
    b8 = udp_read_u8(&r); b16 = udp_read_u16(&r); b32 = udp_read_u32(&r); b64 = udp_read_u64(&r);
    CHECK_U64(b8, 0x12); CHECK_U64(b16, 0x3456); CHECK_U64(b32, 0x789ABCDEu); CHECK_U64(b64, 0x0102030405060708ULL);
    CHECK_U64(udp_reader_remaining(&r), 1);
    CHECK(!udp_read_bytes(&r, blob, 3)); CHECK(r.underflow);                      /* only 1 byte left */
    CHECK_U64(udp_read_u32(&r), 0); CHECK_U64(udp_reader_remaining(&r), 0);       /* sticky underflow, values are 0 */
    udp_reader_init(&r, NULL, 5); CHECK_U64(udp_read_u8(&r), 0); CHECK(r.underflow);
}

/* ================================================================ I/O */
static void test_loopback_send_receive(void) {
    /* A sends 100 bytes to B. Expected: B receives the same bytes, from A's endpoint, statistics updated on both sides. */
    udp_socket_t *a, *b; udp_endpoint_t ea, eb, from; uint8_t out[100], in[2000]; size_t n = 0, sent = 0, i; udp_stats_t sa, sb;
    make_pair(&a, &b, &ea, &eb);
    for (i = 0; i < sizeof(out); i++) out[i] = (uint8_t)(i * 7 + 1);
    CHECK_ST(udp_send_to(a, out, sizeof(out), &eb, &sent), UDP_OK); CHECK_U64(sent, 100);
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, &from, 1000), UDP_OK);
    CHECK_U64(n, 100); CHECK(memcmp(in, out, 100) == 0); CHECK(udp_endpoint_equal(&from, &ea));
    udp_socket_get_stats(a, &sa); udp_socket_get_stats(b, &sb);
    CHECK_U64(sa.datagrams_sent, 1); CHECK_U64(sa.bytes_sent, 100); CHECK_U64(sb.datagrams_received, 1); CHECK_U64(sb.bytes_received, 100);
    udp_socket_reset_stats(a); udp_socket_get_stats(a, &sa); CHECK_U64(sa.datagrams_sent, 0);
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_empty_datagram_and_boundary_sizes(void) {
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; static uint8_t big[2000], in[2000]; size_t n = 99;
    make_pair(&a, &b, &ea, &eb);
    CHECK_ST(udp_send_to(a, NULL, 0, &eb, NULL), UDP_OK);                         /* a zero-length datagram is legal UDP */
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 1000), UDP_OK); CHECK_U64(n, 0);
    CHECK_U64(udp_max_datagram(a), UDP_WRAPPER_MAX_DATAGRAM);
    memset(big, 0x5A, sizeof(big));
    CHECK_ST(udp_send_to(a, big, UDP_WRAPPER_MAX_DATAGRAM, &eb, NULL), UDP_OK);   /* exactly the limit: allowed */
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 1000), UDP_OK); CHECK_U64(n, UDP_WRAPPER_MAX_DATAGRAM);
    CHECK_ST(udp_send_to(a, big, UDP_WRAPPER_MAX_DATAGRAM + 1, &eb, NULL), UDP_ERR_MSG_TOO_LARGE);   /* one byte more: refused */
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 30), UDP_TIMEOUT);     /* ... and nothing was sent */
    CHECK_ST(udp_set_max_datagram(a, 1400), UDP_OK);                              /* lower the limit at run time */
    CHECK_U64(udp_max_datagram(a), 1400);
    CHECK_ST(udp_send_to(a, big, 1401, &eb, NULL), UDP_ERR_MSG_TOO_LARGE);
    CHECK_ST(udp_send_to(a, big, 1400, &eb, NULL), UDP_OK);
    { udp_stats_t st; udp_socket_get_stats(a, &st); CHECK_U64(st.too_large_rejected, 2); }
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_receive_buffer_too_small(void) {
    /* A 50-byte datagram into a 10-byte buffer: UDP_ERR_MSG_TOO_LARGE, datagram discarded, the next one is fine. */
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; uint8_t data[50], small[10], in[100]; size_t n = 7;
    make_pair(&a, &b, &ea, &eb);
    memset(data, 1, sizeof(data));
    udp_send_to(a, data, 50, &eb, NULL);
    CHECK_ST(udp_recv_timeout(b, small, sizeof(small), &n, NULL, 1000), UDP_ERR_MSG_TOO_LARGE); CHECK_U64(n, 0);
    udp_send_to(a, data, 20, &eb, NULL);
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 1000), UDP_OK); CHECK_U64(n, 20);
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_timed_receive(void) {
    /* Nothing is sent. Expected: udp_recv_timeout(60) returns UDP_TIMEOUT after about 60 ms; timeout 0 returns at once. */
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; uint8_t in[100]; size_t n; uint64_t t0, dt;
    make_pair(&a, &b, &ea, &eb);
    t0 = udp_now_ms();
    CHECK_ST(udp_recv_timeout(a, in, sizeof(in), &n, NULL, 60), UDP_TIMEOUT);
    dt = udp_now_ms() - t0;
    CHECK(dt >= 55 && dt < 1000);
    t0 = udp_now_ms();
    CHECK_ST(udp_recv_timeout(a, in, sizeof(in), &n, NULL, 0), UDP_TIMEOUT);
    CHECK(udp_now_ms() - t0 < 50);
    udp_send_to(b, "x", 1, &ea, NULL);                                            /* data arrives while waiting: returns early */
    t0 = udp_now_ms();
    CHECK_ST(udp_recv_timeout(a, in, sizeof(in), &n, NULL, 2000), UDP_OK);
    CHECK(udp_now_ms() - t0 < 1000);
    CHECK(udp_status_is_retryable(UDP_TIMEOUT) && udp_status_is_retryable(UDP_ERR_TRANSIENT) && !udp_status_is_retryable(UDP_ERR_SOCKET));
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_nonblocking_mode(void) {
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; uint8_t in[100]; size_t n;
    make_pair(&a, &b, &ea, &eb);
    CHECK_ST(udp_set_nonblocking(a, 1), UDP_OK);
    CHECK_ST(udp_recv_from(a, in, sizeof(in), &n, NULL), UDP_WOULD_BLOCK);       /* nothing there, returns immediately */
    udp_send_to(b, "hello", 5, &ea, NULL);
    { int tries; udp_status_t st = UDP_WOULD_BLOCK; for (tries = 0; tries < 200 && st == UDP_WOULD_BLOCK; tries++) { st = udp_recv_from(a, in, sizeof(in), &n, NULL); if (st == UDP_WOULD_BLOCK) sleep_ms(5); }
      CHECK_ST(st, UDP_OK); CHECK_U64(n, 5); }
    CHECK_ST(udp_recv_timeout(a, in, sizeof(in), &n, NULL, 30), UDP_TIMEOUT);    /* the timed call still waits in non-blocking mode */
    CHECK_ST(udp_set_nonblocking(a, 0), UDP_OK);
    udp_send_to(b, "again", 5, &ea, NULL);
    CHECK_ST(udp_recv_from(a, in, sizeof(in), &n, NULL), UDP_OK);                /* blocking mode waits for data */
    CHECK_ST(udp_set_broadcast(a, 1), UDP_OK); CHECK_ST(udp_set_reuse_address(a, 1), UDP_OK);
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_sending_to_a_closed_port_does_not_break_receiving(void) {
    /* Sending to a port nobody listens on can produce an ICMP error on some systems (Windows: WSAECONNRESET).
       Expected: the wrapper hides it; later receives still work. */
    udp_socket_t *a, *b; udp_endpoint_t ea, eb, dead; uint8_t in[100]; size_t n; int i;
    make_pair(&a, &b, &ea, &eb);
    dead = eb; udp_socket_destroy(b);
    for (i = 0; i < 5; i++) { udp_status_t st = udp_send_to(a, "x", 1, &dead, NULL); CHECK(st == UDP_OK || st == UDP_ERR_TRANSIENT); }
    sleep_ms(50);
    CHECK_ST(udp_recv_timeout(a, in, sizeof(in), &n, NULL, 30), UDP_TIMEOUT);
    udp_socket_create(&b, UDP_IPV4); udp_send_to(b, "ok", 2, &ea, NULL);
    CHECK_ST(udp_recv_timeout(a, in, sizeof(in), &n, NULL, 1000), UDP_OK);
    udp_socket_destroy(a); udp_socket_destroy(b);
}

/* ================================================================ network simulation */
#if UDP_WRAPPER_SIMULATION
static void test_simulation_send_loss(void) {
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; udp_sim_config_t c; uint8_t in[100]; size_t n; udp_stats_t st; int i, got, dropped1, dropped2;
    make_pair(&a, &b, &ea, &eb);
    memset(&c, 0, sizeof(c));
    c.send_loss_percent = 100.0; c.seed = 1;                                      /* 100% loss: every send "succeeds", nothing arrives */
    CHECK_ST(udp_socket_set_simulation(a, &c), UDP_OK);
    for (i = 0; i < 20; i++) CHECK_ST(udp_send_to(a, "x", 1, &eb, NULL), UDP_OK);
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 50), UDP_TIMEOUT);
    udp_socket_get_stats(a, &st); CHECK_U64(st.sim_dropped_send, 20); CHECK_U64(st.datagrams_sent, 0);

    c.send_loss_percent = 0.0;                                                    /* 0%: everything arrives */
    udp_socket_set_simulation(a, &c); udp_socket_reset_stats(a);
    for (i = 0; i < 50; i++) udp_send_to(a, "x", 1, &eb, NULL);
    for (got = 0; udp_recv_timeout(b, in, sizeof(in), &n, NULL, 100) == UDP_OK; got++) {}
    CHECK(got == 50);

    c.send_loss_percent = 50.0; c.seed = 42;                                      /* 50%: about half; same seed = same pattern */
    udp_socket_set_simulation(a, &c); udp_socket_reset_stats(a);
    for (i = 0; i < 2000; i++) udp_send_to(a, "x", 1, &eb, NULL);
    udp_socket_get_stats(a, &st); dropped1 = (int)st.sim_dropped_send;
    CHECK(dropped1 > 850 && dropped1 < 1150);
    CHECK_U64(st.sim_dropped_send + st.datagrams_sent, 2000);
    for (got = 0; udp_recv_timeout(b, in, sizeof(in), &n, NULL, 100) == UDP_OK; got++) {}
    CHECK(got == 2000 - dropped1);
    udp_socket_set_simulation(a, &c); udp_socket_reset_stats(a);                  /* reseeding repeats the pattern exactly */
    for (i = 0; i < 2000; i++) udp_send_to(a, "x", 1, &eb, NULL);
    udp_socket_get_stats(a, &st); dropped2 = (int)st.sim_dropped_send;
    CHECK(dropped1 == dropped2);

    { udp_sim_config_t bad; memset(&bad, 0, sizeof(bad));
      bad.send_loss_percent = 101.0; CHECK_ST(udp_socket_set_simulation(a, &bad), UDP_ERR_INVALID_ARG);
      bad.send_loss_percent = -1.0;  CHECK_ST(udp_socket_set_simulation(a, &bad), UDP_ERR_INVALID_ARG);
      bad.send_loss_percent = 0.0; bad.recv_loss_percent = NAN; CHECK_ST(udp_socket_set_simulation(a, &bad), UDP_ERR_INVALID_ARG); }
    CHECK_ST(udp_socket_set_simulation(a, NULL), UDP_OK);                         /* NULL turns the simulation off */
    { udp_sim_config_t cur; udp_socket_get_simulation(a, &cur); CHECK(cur.send_loss_percent == 0.0); }
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_simulation_receive_loss(void) {
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; udp_sim_config_t c; uint8_t in[100]; size_t n; udp_stats_t st; int i;
    make_pair(&a, &b, &ea, &eb);
    memset(&c, 0, sizeof(c)); c.recv_loss_percent = 100.0; c.seed = 3;
    udp_socket_set_simulation(b, &c);
    for (i = 0; i < 10; i++) udp_send_to(a, "x", 1, &eb, NULL);
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 100), UDP_TIMEOUT);
    udp_socket_get_stats(b, &st); CHECK_U64(st.sim_dropped_recv, 10); CHECK_U64(st.datagrams_received, 0);
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_simulation_latency(void) {
    /* Receiver holds every datagram back for 80 ms. Expected: not available after 20 ms, delivered after about 80 ms. */
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; udp_sim_config_t c; uint8_t in[100]; size_t n; uint64_t t0, dt; udp_stats_t st;
    make_pair(&a, &b, &ea, &eb);
    memset(&c, 0, sizeof(c)); c.latency_ms = 80; c.seed = 1;
    udp_socket_set_simulation(b, &c);
    t0 = udp_now_ms();
    udp_send_to(a, "late", 4, &eb, NULL);
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 20), UDP_TIMEOUT);
    CHECK_ST(udp_recv_timeout(b, in, sizeof(in), &n, NULL, 1000), UDP_OK);
    dt = udp_now_ms() - t0;
    CHECK(dt >= 75 && dt < 600); CHECK_U64(n, 4); CHECK(memcmp(in, "late", 4) == 0);
    udp_socket_get_stats(b, &st); CHECK_U64(st.sim_delayed, 1); CHECK_U64(st.datagrams_received, 1);
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_simulation_jitter_reorders_packets(void) {
    /* Latency 10 ms plus random jitter up to 80 ms on 60 numbered datagrams. Expected: all 60 arrive, not in sending order. */
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; udp_sim_config_t c; uint8_t in[16]; size_t n; int i, got = 0, inversions = 0, last = -1; char seen[60];
    make_pair(&a, &b, &ea, &eb);
    memset(&c, 0, sizeof(c)); c.latency_ms = 10; c.jitter_ms = 80; c.seed = 3;
    udp_socket_set_simulation(b, &c);
    memset(seen, 0, sizeof(seen));
    for (i = 0; i < 60; i++) { uint8_t v = (uint8_t)i; udp_send_to(a, &v, 1, &eb, NULL); }
    while (got < 60 && udp_recv_timeout(b, in, sizeof(in), &n, NULL, 1000) == UDP_OK) {
        if (n == 1 && in[0] < 60) { seen[in[0]] = 1; if ((int)in[0] < last) inversions++; last = in[0]; }
        got++;
    }
    CHECK(got == 60); CHECK(inversions > 0);
    for (i = 0; i < 60; i++) CHECK(seen[i] == 1);
    udp_socket_destroy(a); udp_socket_destroy(b);
}

static void test_simulation_destroy_with_pending_delayed_packets(void) {
    /* Destroying a socket that still holds delayed datagrams must free them (checked by the sanitizer builds). */
    udp_socket_t *a, *b; udp_endpoint_t ea, eb; udp_sim_config_t c; uint8_t in[16]; size_t n; int i;
    make_pair(&a, &b, &ea, &eb);
    memset(&c, 0, sizeof(c)); c.latency_ms = 5000;
    udp_socket_set_simulation(b, &c);
    for (i = 0; i < 40; i++) udp_send_to(a, "x", 1, &eb, NULL);
    udp_recv_timeout(b, in, sizeof(in), &n, NULL, 100);                           /* pulls the packets into the delay queue */
    udp_socket_destroy(a); udp_socket_destroy(b);
    CHECK(1);
}
#endif

/* ================================================================ threads */
#if UDP_WRAPPER_THREAD_SAFE
typedef struct { udp_socket_t* a; udp_socket_t* b; udp_endpoint_t eb; volatile long stop; volatile long received; int per_sender; } thread_ctx_t;

static void sender_thread(void* p) {
    thread_ctx_t* c = (thread_ctx_t*)p; int i; uint8_t payload[32];
    memset(payload, 0x42, sizeof(payload));
    for (i = 0; i < c->per_sender; i++) { udp_send_to(c->a, payload, sizeof(payload), &c->eb, NULL); if (i % 500 == 499) sleep_ms(1); }
}
static void receiver_thread(void* p) {
    thread_ctx_t* c = (thread_ctx_t*)p; uint8_t in[2000]; size_t n;
    for (;;) {                                           /* keep draining until stopped AND nothing is left */
        if (udp_recv_timeout(c->b, in, sizeof(in), &n, NULL, 20) == UDP_OK) atomic_set(&c->received, atomic_get(&c->received) + 1);
        else if (atomic_get(&c->stop) != 0) break;
    }
}
static void stats_thread(void* p) {
    thread_ctx_t* c = (thread_ctx_t*)p; udp_stats_t st; udp_sim_config_t cfg; int i = 0;
    while (atomic_get(&c->stop) == 0) {
        udp_socket_get_stats(c->a, &st); udp_socket_get_stats(c->b, &st);
        memset(&cfg, 0, sizeof(cfg)); cfg.send_loss_percent = (i++ % 2) ? 10.0 : 20.0; cfg.seed = 7;   /* changing settings while others send */
        udp_socket_set_simulation(c->a, &cfg);
        sleep_ms(1);
    }
}

static void test_threads_sender_receiver_and_statistics(void) {
    /* Two sender threads share one socket, one receiver thread waits in udp_recv_timeout on the other socket, and a
       third thread reads statistics and changes the simulation settings. Expected: no hang, no lost count:
       sent + dropped == attempted, and (almost) everything sent is received. Run under ThreadSanitizer for data races. */
    thread_ctx_t ctx; thread_t s1, s2, rx, mon; udp_endpoint_t ea; udp_stats_t st; udp_sim_config_t cfg; long received;
    memset(&ctx, 0, sizeof(ctx));
    make_pair(&ctx.a, &ctx.b, &ea, &ctx.eb);
    ctx.per_sender = 3000;
    memset(&cfg, 0, sizeof(cfg)); cfg.send_loss_percent = 10.0; cfg.seed = 5;
    udp_socket_set_simulation(ctx.a, &cfg);
    rx = thread_spawn(receiver_thread, &ctx); mon = thread_spawn(stats_thread, &ctx);
    s1 = thread_spawn(sender_thread, &ctx); s2 = thread_spawn(sender_thread, &ctx);
    thread_join(s1); thread_join(s2);
    sleep_ms(100);
    atomic_set(&ctx.stop, 1);
    thread_join(rx); thread_join(mon);
    udp_socket_get_stats(ctx.a, &st);
    received = atomic_get(&ctx.received);
    CHECK_U64(st.datagrams_sent + st.sim_dropped_send, 6000);
    CHECK((unsigned long long)received <= st.datagrams_sent);
    CHECK((unsigned long long)received * 100u >= st.datagrams_sent * 99u);
    udp_socket_destroy(ctx.a); udp_socket_destroy(ctx.b);
}
#endif

/* ================================================================ runner */
typedef struct { const char* name; void (*fn)(void); } test_case_t;

int main(void) {
    static const test_case_t tests[] = {
        {"startup_cleanup_refcount", test_startup_cleanup_refcount},
        {"invalid_arguments", test_invalid_arguments},
        {"bind_conflict_and_last_error", test_bind_conflict_and_last_error},
        {"endpoints", test_endpoints},
        {"byte_order_and_writer_reader", test_byte_order_and_writer_reader},
        {"loopback_send_receive", test_loopback_send_receive},
        {"empty_datagram_and_boundary_sizes", test_empty_datagram_and_boundary_sizes},
        {"receive_buffer_too_small", test_receive_buffer_too_small},
        {"timed_receive", test_timed_receive},
        {"nonblocking_mode", test_nonblocking_mode},
        {"sending_to_a_closed_port", test_sending_to_a_closed_port_does_not_break_receiving},
#if UDP_WRAPPER_SIMULATION
        {"simulation_send_loss", test_simulation_send_loss},
        {"simulation_receive_loss", test_simulation_receive_loss},
        {"simulation_latency", test_simulation_latency},
        {"simulation_jitter_reorders_packets", test_simulation_jitter_reorders_packets},
        {"simulation_destroy_with_pending_packets", test_simulation_destroy_with_pending_delayed_packets},
#endif
#if UDP_WRAPPER_THREAD_SAFE
        {"threads_sender_receiver_and_statistics", test_threads_sender_receiver_and_statistics},
#endif
    };
    size_t i; int failed_tests = 0;
    printf("udp_wrapper tests (thread_safe=%d simulation=%d max_datagram=%d)\n", UDP_WRAPPER_THREAD_SAFE, UDP_WRAPPER_SIMULATION, UDP_WRAPPER_MAX_DATAGRAM);
    for (i = 0; i < sizeof(tests) / sizeof(tests[0]); i++) {
        int before = g_failures;
        printf("[ RUN  ] %s\n", tests[i].name);
        tests[i].fn();
        if (g_failures == before) printf("[  OK  ] %s\n", tests[i].name);
        else { printf("[ FAIL ] %s\n", tests[i].name); failed_tests++; }
    }
    udp_cleanup();
    printf("\n%d tests, %d checks, %d failed checks, %d failed tests\n", (int)(sizeof(tests) / sizeof(tests[0])), g_checks, g_failures, failed_tests);
    return failed_tests == 0 ? 0 : 1;
}
