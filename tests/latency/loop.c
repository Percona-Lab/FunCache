// One connection: send a query, read the whole answer, note the time. The login is done by Python.
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e6 + t.tv_nsec / 1e3; }
static int request(char *q, size_t room, const char *format, uint64_t number, int row, int pg) {
    int head = 5, l = snprintf(q + head, room - head, format, (unsigned long long)number, row);
    if (pg) { l += 5; q[0] = 'Q'; q[1] = 0; q[2] = 0; q[3] = l >> 8; q[4] = l; return l + 1; }
    l += 1; q[0] = l; q[1] = l >> 8; q[2] = 0; q[3] = 0; q[4] = 3; return l + 4;
}
// `format` gets a number that no query had before (or 5 with vary = 0), and a row. Returns how many were done, or -1 after an error.
int run(int fd, int pg, const char *format, uint64_t first, int vary, int rows, double seconds, float *us, int most) {
    static __thread unsigned char b[1 << 20];
    double end = now() + seconds * 1e6; int n = 0;
    while (n < most) {
        char q[1000]; int l = request(q, sizeof q, format, vary ? first + n : 5, (int)((first + n) * 7919 % rows) + 1, pg);
        double t = now(); if (t > end) break;
        if (write(fd, q, l) != l) return -1;
        size_t have = 0, at = 0; int ends = 0, head = pg ? 5 : 4;
        while (ends < (pg ? 1 : 2)) {
            size_t p = 0;
            for (;;) {
                if (have - at >= (size_t)head) {
                    p = pg ? (b[at + 1] << 24 | b[at + 2] << 16 | b[at + 3] << 8 | b[at + 4]) + 1 : (b[at] | b[at + 1] << 8 | b[at + 2] << 16) + 4;
                    if (have - at >= p) break;
                }
                if (at == have) at = have = 0;
                if (have == sizeof b) return -1;
                ssize_t r = read(fd, b + have, sizeof b - have); if (r <= 0) return -1; have += r;
            }
            unsigned char h = pg ? b[at] : b[at + 4];
            if (pg ? h == 'E' : h == 0xff) return -1;
            if (pg ? h == 'Z' : h == 0xfe && p < 13) ends++;
            at += p;
        }
        us[n++] = now() - t;
    }
    return n;
}
