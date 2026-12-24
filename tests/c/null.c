/* SPDX-License-Identifier: MIT
 *
 * NULL for every pointer of every function: an error or nothing, never a crash. Then the
 * numbers and structures of the header, which the test compares with those of the library. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "oxy_link.h"

#define invalid(call) same(__LINE__, #call, call, OXY_LINK_INVALID)

static void same(int line, const char *what, int got, int want)
{
    if (got != want) {
        fprintf(stderr, "line %d: %s gave %d, not %d (%s)\n", line, what, got, want, oxy_link_last_error());
        exit(1);
    }
}

static void check(int line, int ok)
{
    if (!ok) {
        fprintf(stderr, "line %d\n", line);
        exit(1);
    }
}

static int handler(void *user, const char *method, const void *data, size_t len, oxy_link_bytes *reply)
{
    (void)user, (void)method, (void)data, (void)len, (void)reply;
    return 0;
}

int main(void)
{
    uint32_t abi = 0;
    oxy_link_connection *c;
    oxy_link_listener *l;
    oxy_link_buffer *b;
    oxy_link_request *r;
    oxy_link_task *t;
    oxy_link_stats s;
    oxy_link_options o;
    oxy_link_bytes *bytes = oxy_link_bytes_new();

    check(__LINE__, oxy_link_version(NULL) && oxy_link_version(&abi) && abi == OXY_LINK_ABI);
    check(__LINE__, strlen(oxy_link_last_error()) == 0);
    oxy_link_options_init(NULL);

    invalid(oxy_link_connect(NULL, "x", NULL, &c));
    invalid(oxy_link_connect("host", NULL, NULL, &c));
    invalid(oxy_link_listen(NULL, "x", NULL, &l));
    invalid(oxy_link_listen("host", NULL, NULL, &l));
    memset(&o, 0, sizeof o);
    invalid(oxy_link_connect("host", "x", &o, &c));
    invalid(oxy_link_accept(NULL, 0, &c));
    invalid(oxy_link_accept(NULL, 0, NULL));
    invalid(oxy_link_listener_close(NULL));
    oxy_link_listener_free(NULL);

    check(__LINE__, !oxy_link_bytes_data(NULL) && !oxy_link_bytes_len(NULL));
    invalid(oxy_link_bytes_append(NULL, "x", 1));
    invalid(oxy_link_bytes_append(bytes, NULL, 1));
    check(__LINE__, !oxy_link_bytes_append(bytes, NULL, 0) && oxy_link_bytes_len(bytes) == 0);
    oxy_link_bytes_free(NULL);

    invalid(oxy_link_send(NULL, "x", 1, 0));
    invalid(oxy_link_recv(NULL, 0, bytes, &b));
    invalid(oxy_link_recv(NULL, 0, NULL, NULL));
    invalid(oxy_link_alloc(NULL, 1, 0, &b));
    check(__LINE__, !oxy_link_buffer_data(NULL) && !oxy_link_buffer_len(NULL));
    invalid(oxy_link_send_buffer(NULL, NULL, 0, 0));
    oxy_link_buffer_free(NULL);
    check(__LINE__, !oxy_link_buffer_space(NULL));

    invalid(oxy_link_call(NULL, "x", NULL, 0, 0, bytes));
    invalid(oxy_link_call(NULL, NULL, NULL, 0, 0, NULL));
    invalid(oxy_link_serve_one(NULL, 0, handler, NULL));
    invalid(oxy_link_serve_one(NULL, 0, NULL, NULL));
    invalid(oxy_link_next_call(NULL, 0, &r));
    invalid(oxy_link_next_call(NULL, 0, NULL));
    check(__LINE__, !oxy_link_request_method(NULL) && !oxy_link_request_data(NULL) && !oxy_link_request_len(NULL));
    invalid(oxy_link_answer(NULL, 0, NULL, 0, 0));
    oxy_link_request_free(NULL);
    invalid(oxy_link_flush(NULL, 0));

    invalid(oxy_link_send_begin(NULL, "x", 1, 0, &t));
    check(__LINE__, !t);
    invalid(oxy_link_send_begin(NULL, "x", 1, 0, NULL));
    invalid(oxy_link_send_buffer_begin(NULL, NULL, 0, 0, &t));
    invalid(oxy_link_call_begin(NULL, "x", NULL, 0, 0, bytes, &t));
    invalid(oxy_link_call_begin(NULL, "x", NULL, 0, 0, NULL, NULL));
    invalid(oxy_link_task_wait(NULL, 0));
    oxy_link_task_free(NULL);

    invalid(oxy_link_stats_get(NULL, &s));
    invalid(oxy_link_close(NULL, NULL));
    oxy_link_free(NULL);
    oxy_link_bytes_free(bytes);

#define FIELD(type, field) printf(#type "." #field " %zu %zu\n", offsetof(type, field), sizeof(((type *)0)->field))
#define NUMBER(name) printf(#name " %d\n", (int)name)
    printf("oxy_link_options %zu\noxy_link_stats %zu\n", sizeof(oxy_link_options), sizeof(oxy_link_stats));
    FIELD(oxy_link_options, size);
    FIELD(oxy_link_options, ring_bytes);
    FIELD(oxy_link_options, flags);
    FIELD(oxy_link_options, buffer_bytes);
    FIELD(oxy_link_options, max_message);
    FIELD(oxy_link_options, spin_us);
    FIELD(oxy_link_options, connect_timeout_ms);
    FIELD(oxy_link_stats, path);
    FIELD(oxy_link_stats, sent);
    FIELD(oxy_link_stats, received);
    FIELD(oxy_link_stats, sent_bytes);
    FIELD(oxy_link_stats, received_bytes);
    FIELD(oxy_link_stats, sleeps);
    FIELD(oxy_link_stats, wakes);
    NUMBER(OXY_LINK_DEFECT);
    NUMBER(OXY_LINK_OK);
    NUMBER(OXY_LINK_TIMEOUT);
    NUMBER(OXY_LINK_ENDED);
    NUMBER(OXY_LINK_REFUSED);
    NUMBER(OXY_LINK_UNREACHABLE);
    NUMBER(OXY_LINK_TOO_LARGE);
    NUMBER(OXY_LINK_UNREAD);
    NUMBER(OXY_LINK_CALL_FAILED);
    NUMBER(OXY_LINK_INVALID);
    NUMBER(OXY_LINK_IO);
    NUMBER(OXY_LINK_ABI);
    NUMBER(OXY_LINK_FORCE_VSOCK);
    NUMBER(OXY_LINK_BUFFER_BYTES);
    NUMBER(OXY_LINK_PATH_SHARED);
    NUMBER(OXY_LINK_PATH_VSOCK);
    return 0;
}
