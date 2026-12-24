/* SPDX-License-Identifier: MIT
 *
 * Frames from one program to another through shared memory, then a question about them.
 *
 *     cc frames.c -I../include -loxy_link -o frames
 *     frames serve PEER       on one side
 *     frames send PEER        on the other
 *
 * PEER is `host` in a guest and the machine's name on the host. */
#include <oxy_link.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { FRAMES = 30, SIZE = 1920 * 1080, FOREVER = -1 };

struct seen {
    unsigned long count, bytes;
};

static void check(int code)
{
    if (code) {
        fprintf(stderr, "%s\n", oxy_link_last_error());
        exit(1);
    }
}

static int summary(void *user, const char *method, const void *data, size_t len, oxy_link_bytes *reply)
{
    const struct seen *s = user;
    char text[80];
    (void)method, (void)data, (void)len;
    int n = snprintf(text, sizeof text, "%lu frames, %lu bytes", s->count, s->bytes);
    return oxy_link_bytes_append(reply, text, (size_t)n);
}

static int receive(const oxy_link_connection *c)
{
    struct seen s = {0, 0};
    oxy_link_bytes *message = oxy_link_bytes_new();
    oxy_link_buffer *frame;
    int code;
    while ((code = oxy_link_recv(c, FOREVER, message, &frame)) == 0 && frame) {
        /* The frame itself, not a copy: oxy_link_buffer_data(frame). */
        s.count++;
        s.bytes += oxy_link_buffer_len(frame);
        oxy_link_buffer_free(frame); /* the sender has the room back */
    }
    oxy_link_bytes_free(message);
    return code ? code : oxy_link_serve_one(c, FOREVER, summary, &s);
}

static void serve(const char *peer)
{
    oxy_link_listener *l;
    oxy_link_connection *c;
    check(oxy_link_listen(peer, "frames", NULL, &l));
    puts("ready");
    fflush(stdout);
    for (;;) {
        check(oxy_link_accept(l, FOREVER, &c));
        if (receive(c))
            fprintf(stderr, "%s\n", oxy_link_last_error());
        oxy_link_free(c);
    }
}

static void send_frames(const char *peer)
{
    oxy_link_options o;
    oxy_link_connection *c;
    oxy_link_stats stats;
    oxy_link_bytes *answer = oxy_link_bytes_new();
    oxy_link_options_init(&o);
    o.buffer_bytes = 4 * (uint64_t)SIZE;
    o.flags |= OXY_LINK_BUFFER_BYTES;
    check(oxy_link_connect(peer, "frames", &o, &c));
    for (int i = 0; i < FRAMES; i++) {
        oxy_link_buffer *frame;
        /* Waits while the other side still has every buffer. */
        check(oxy_link_alloc(c, SIZE, FOREVER, &frame));
        memset(oxy_link_buffer_data(frame), i, SIZE);
        check(oxy_link_send_buffer(c, frame, SIZE, FOREVER));
    }
    check(oxy_link_send(c, "end", 3, FOREVER));
    check(oxy_link_call(c, "summary", NULL, 0, 10000, answer));
    check(oxy_link_stats_get(c, &stats));
    printf("%.*s over %s\n", (int)oxy_link_bytes_len(answer), (const char *)oxy_link_bytes_data(answer),
           stats.path == OXY_LINK_PATH_SHARED ? "shared" : "vsock");
    oxy_link_bytes_free(answer);
    oxy_link_free(c);
}

int main(int argc, char **argv)
{
    if (argc != 3)
        return fprintf(stderr, "frames serve|send PEER\n"), 2;
    if (strcmp(argv[1], "serve") == 0)
        serve(argv[2]);
    else
        send_frames(argv[2]);
    return 0;
}
