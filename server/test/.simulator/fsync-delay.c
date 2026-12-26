/*
 * Simulate a slow disk (Linux): delay every fsync/fdatasync and count the calls
 * (the size of FSYNC_COUNT_FILE is the counter).
 *   gcc -shared -fPIC -o /tmp/fsync-delay.so fsync-delay.c -ldl
 *   FSYNC_DELAY_MS=50 LD_PRELOAD=/tmp/fsync-delay.so node daq-sqlite-bench.js
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <unistd.h>

static atomic_long calls;

static void slow(void) {
    const char *ms = getenv("FSYNC_DELAY_MS");
    const char *file = getenv("FSYNC_COUNT_FILE");
    atomic_fetch_add(&calls, 1);
    if (ms) usleep(atoi(ms) * 1000);
    if (file) truncate(file, atomic_load(&calls));     /* the size is the counter */
}

int fsync(int fd) {
    static int (*real)(int);
    if (!real) real = dlsym(RTLD_NEXT, "fsync");
    slow();
    return real(fd);
}

int fdatasync(int fd) {
    static int (*real)(int);
    if (!real) real = dlsym(RTLD_NEXT, "fdatasync");
    slow();
    return real(fd);
}
