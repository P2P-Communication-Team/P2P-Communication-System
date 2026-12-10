/*
 * loss_shim.c - optional test tool (no root needed): makes a REAL run of the node lose / duplicate UDP datagrams.
 *
 * It is an LD_PRELOAD library which intercepts sendto():
 *     P2P_LOSS=0.15   drop 15% of all outgoing datagrams        (data, ACKs, heartbeats - everything)
 *     P2P_DUP=0.05    send 5% of the datagrams twice
 * Loss is OFF until the process receives SIGUSR1 (so the mesh can form first); SIGUSR2 switches it off again.
 * Set P2P_LOSS_START_ON=1 to start with loss already on.
 *
 *   LD_PRELOAD=./build/libloss.so P2P_LOSS=0.15 ./build/p2p_node 9001
 *   kill -USR1 <pid>      # loss on
 * On exit the library prints how many datagrams it dropped to stderr.
 *
 * P2P_WIRE_DUMP=<file>   "eavesdropper": append every datagram that really leaves the process to <file>
 *                        (4-byte big-endian length + bytes). tools/verify_demo.py searches it to prove that no chat text
 *                        is readable on the wire.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t g_on = 0;
static double g_loss = 0.0, g_dup = 0.0;
static volatile unsigned long g_total = 0, g_dropped = 0, g_duplicated = 0;

static void on_usr1(int s) { (void)s; g_on = 1; }
static void on_usr2(int s) { (void)s; g_on = 0; }

__attribute__((constructor)) static void shim_init(void) {
    const char *l = getenv("P2P_LOSS"), *d = getenv("P2P_DUP");
    g_loss = l ? atof(l) : 0.0;
    g_dup = d ? atof(d) : 0.0;
    if (getenv("P2P_LOSS_START_ON")) g_on = 1;
    signal(SIGUSR1, on_usr1);
    signal(SIGUSR2, on_usr2);
}

__attribute__((destructor)) static void shim_done(void) {
    if (g_loss > 0.0 || g_dup > 0.0) {
        char msg[160];
        int n = snprintf(msg, sizeof msg, "[loss_shim] datagrams sent=%lu dropped=%lu duplicated=%lu\n",
                         g_total, g_dropped, g_duplicated);
        if (n > 0) { ssize_t w = write(2, msg, (size_t)n); (void)w; }
    }
}

static int g_dump_fd = -2;
static void dump_datagram(const void *buf, size_t len) {
    if (g_dump_fd == -2) {
        const char *p = getenv("P2P_WIRE_DUMP");
        g_dump_fd = p ? open(p, O_WRONLY | O_CREAT | O_APPEND, 0600) : -1;
    }
    if (g_dump_fd < 0) return;
    unsigned char *tmp = (unsigned char *)malloc(len + 4);
    if (!tmp) return;
    tmp[0] = (unsigned char)(len >> 24); tmp[1] = (unsigned char)(len >> 16);
    tmp[2] = (unsigned char)(len >> 8);  tmp[3] = (unsigned char)len;
    memcpy(tmp + 4, buf, len);
    ssize_t w = write(g_dump_fd, tmp, len + 4);                 // one write per datagram (O_APPEND keeps them whole)
    (void)w;
    free(tmp);
}

static double rnd01(void) {
    static __thread unsigned st = 0;
    if (!st) st = (unsigned)time(NULL) ^ (unsigned)(getpid() * 2654435761u) ^ (unsigned)(unsigned long)pthread_self();
    return rand_r(&st) / (double)RAND_MAX;
}

ssize_t sendto(int fd, const void *buf, size_t len, int flags, const struct sockaddr *addr, socklen_t alen) {
    static ssize_t (*real)(int, const void *, size_t, int, const struct sockaddr *, socklen_t) = NULL;
    if (!real) real = (ssize_t (*)(int, const void *, size_t, int, const struct sockaddr *, socklen_t))dlsym(RTLD_NEXT, "sendto");
    g_total++;
    if (g_on) {
        if (g_loss > 0.0 && rnd01() < g_loss) { g_dropped++; return (ssize_t)len; }   // pretend it was sent
        if (g_dup > 0.0 && rnd01() < g_dup) { g_duplicated++; dump_datagram(buf, len); real(fd, buf, len, flags, addr, alen); }
    }
    dump_datagram(buf, len);
    return real(fd, buf, len, flags, addr, alen);
}
