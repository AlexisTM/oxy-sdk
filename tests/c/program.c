/* SPDX-License-Identifier: MIT
 *
 * The C interface from both ends: `serve PEER` answers, `use PEER` asks. Exits with 0 when all
 * was as it should be. */
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "oxy_link.h"

#undef assert
#define assert(x) \
    do { \
        if (!(x)) { \
            fprintf(stderr, "line %d: %s (%s)\n", __LINE__, #x, oxy_link_last_error()); \
            exit(1); \
        } \
    } while (0)

static int handler(void *user, const char *method, const void *data, size_t len, oxy_link_bytes *reply) {
    ++*(int *)user;
    if (strcmp(method, "upper")) {
        oxy_link_bytes_append(reply, "no such method", 14);
        return 1;
    }
    for (size_t i = 0; i < len; i++) {
        char c = ((const char *)data)[i];
        c = c >= 'a' && c <= 'z' ? c - 32 : c;
        oxy_link_bytes_append(reply, &c, 1);
    }
    return 0;
}

static void serve(const char *peer) {
    oxy_link_listener *l;
    oxy_link_connection *c;
    oxy_link_buffer *b;
    oxy_link_bytes *in = oxy_link_bytes_new();
    int calls = 0, r;
    assert(!oxy_link_listen(peer, "c.test", NULL, &l));
    printf("ready\n");
    fflush(stdout);
    assert(!oxy_link_accept(l, 20000, &c));
    assert(!oxy_link_recv(c, 20000, in, &b) && !b);
    assert(!oxy_link_send(c, oxy_link_bytes_data(in), oxy_link_bytes_len(in), -1));
    assert(!oxy_link_recv(c, 20000, in, &b) && b);
    size_t n = oxy_link_buffer_len(b);
    unsigned char *p = oxy_link_buffer_data(b), sum = 0;
    for (size_t i = 0; i < n; i++)
        sum += p[i];
    oxy_link_buffer_free(b);
    assert(!oxy_link_send(c, &sum, 1, -1));
    oxy_link_request *q;
    assert(oxy_link_next_call(c, 20000, &q) == 0 && !strcmp(oxy_link_request_method(q), "twice") && oxy_link_request_len(q) == 3);
    assert(!oxy_link_bytes_append(in, oxy_link_request_data(q), 3) && !oxy_link_answer(q, 0, oxy_link_request_data(q), 3, 20000));
    while (!(r = oxy_link_serve_one(c, -1, handler, &calls)))
        ;
    assert(r == OXY_LINK_ENDED && calls == 2 && strstr(oxy_link_last_error(), "all done"));
    oxy_link_free(c);
    assert(!oxy_link_listener_close(l) && oxy_link_accept(l, -1, &c) == OXY_LINK_ENDED);
    oxy_link_listener_free(l);
    oxy_link_bytes_free(in);
}

static void use(const char *peer, int vsock) {
    oxy_link_options o;
    oxy_link_connection *c = NULL;
    oxy_link_buffer *b;
    oxy_link_bytes *in = oxy_link_bytes_new();
    oxy_link_stats s;
    int r;
    assert(oxy_link_connect(peer, "a b", NULL, &c) == OXY_LINK_INVALID);
    assert(oxy_link_connect(peer, "nobody", NULL, &c) == OXY_LINK_REFUSED && !c);
    assert(oxy_link_connect("/none", "x", NULL, &c) == OXY_LINK_UNREACHABLE);
    assert(oxy_link_connect(NULL, "x", NULL, &c) == OXY_LINK_INVALID);
    assert(oxy_link_send(NULL, "x", 1, 0) == OXY_LINK_INVALID);
    oxy_link_options_init(&o);
    o.flags |= OXY_LINK_BUFFER_BYTES | (vsock ? OXY_LINK_FORCE_VSOCK : 0);
    o.buffer_bytes = 1 << 20;
    assert(!oxy_link_connect(peer, "c.test", &o, &c));
    assert(oxy_link_recv(c, 20, in, &b) == OXY_LINK_TIMEOUT);
    assert(!oxy_link_send(c, "hello", 5, -1));
    assert(!oxy_link_recv(c, 20000, in, &b) && !b);
    assert(oxy_link_bytes_len(in) == 5 && !memcmp(oxy_link_bytes_data(in), "hello", 5));
    assert(vsock || oxy_link_alloc(c, 2 << 20, 0, &b) == OXY_LINK_TOO_LARGE);
    assert(!oxy_link_alloc(c, 1000, 20000, &b));
    memset(oxy_link_buffer_data(b), 1, 1000);
    assert(!oxy_link_send_buffer(c, b, 100, -1));
    assert(!oxy_link_recv(c, 20000, in, &b) && !b && *(const char *)oxy_link_bytes_data(in) == 100);
    oxy_link_task *t;
    r = oxy_link_call_begin(c, "twice", "two", 3, 0, in, &t);
    assert(r == OXY_LINK_TIMEOUT ? t != NULL : r == 0 && !t);
    while (r == OXY_LINK_TIMEOUT)
        r = oxy_link_task_wait(t, 1);
    assert(!r && oxy_link_bytes_len(in) == 3 && !memcmp(oxy_link_bytes_data(in), "two", 3));
    oxy_link_task_free(t);
    assert(!oxy_link_call(c, "upper", "shout", 5, 20000, in));
    assert(oxy_link_bytes_len(in) == 5 && !memcmp(oxy_link_bytes_data(in), "SHOUT", 5));
    assert(oxy_link_call(c, "x", NULL, 0, 20000, in) == OXY_LINK_CALL_FAILED && !strcmp(oxy_link_last_error(), "no such method"));
    assert(!oxy_link_stats_get(c, &s) && s.path == (vsock ? OXY_LINK_PATH_VSOCK : OXY_LINK_PATH_SHARED) && s.sent == 5);
    assert(!oxy_link_close(c, "all done"));
    assert(oxy_link_send(c, "x", 1, -1) == OXY_LINK_ENDED);
    oxy_link_free(c);
    oxy_link_bytes_free(in);
}

int main(int argc, char **argv) {
    if (argc == 3 && !strcmp(argv[1], "serve"))
        serve(argv[2]);
    else if (argc == 3)
        use(argv[2], !strcmp(argv[1], "use-vsock"));
    else
        return 2;
    return 0;
}
