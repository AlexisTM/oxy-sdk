/* SPDX-License-Identifier: MIT
 *
 * Programs in a guest and on the host that talk over shared memory: the C interface of
 * liboxy_link. The guide is the README.md of oxy-sdk.
 *
 * Every function that returns int returns 0 or one of the OXY_LINK_ codes;
 * oxy_link_last_error() then has the words for it, for this thread and until its next call.
 * Those are all the codes there are. A null pointer where one is needed is OXY_LINK_INVALID.
 * A timeout is in milliseconds; a negative one waits for as long as it takes.
 * A connection and a listener may be used from several threads at a time; bytes, a buffer, a
 * request and a task by one at a time. Nothing may be used by a thread while another frees it:
 * close it, wait for the threads that use it, then free it. */
#ifndef OXY_LINK_H
#define OXY_LINK_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* The interface this header describes. A library with another number does not fit it. */
#define OXY_LINK_ABI 1u

enum {
    OXY_LINK_DEFECT = -1,     /* a defect inside the library; free the connection */
    OXY_LINK_OK = 0,
    OXY_LINK_TIMEOUT = 1,     /* the time is up; the connection goes on */
    OXY_LINK_ENDED = 2,       /* the connection is over; the text says which side ended it and why */
    OXY_LINK_REFUSED = 3,     /* no such service, not allowed, or no room */
    OXY_LINK_UNREACHABLE = 4, /* no such machine, it does not run, or its link is off */
    OXY_LINK_TOO_LARGE = 5,   /* a buffer or a method's name longer than it may be */
    OXY_LINK_UNREAD = 6,      /* messages of another kind have to be received first */
    OXY_LINK_CALL_FAILED = 7, /* the service answered with an error */
    OXY_LINK_INVALID = 8,     /* an argument that cannot be */
    OXY_LINK_IO = 9           /* the system refused something, as descriptors or memory */
};

typedef struct oxy_link_connection oxy_link_connection;
typedef struct oxy_link_listener oxy_link_listener;
typedef struct oxy_link_buffer oxy_link_buffer;
typedef struct oxy_link_bytes oxy_link_bytes;
typedef struct oxy_link_request oxy_link_request;
typedef struct oxy_link_task oxy_link_task;

#define OXY_LINK_FORCE_VSOCK 1u /* do not use the shared memory */
#define OXY_LINK_BUFFER_BYTES 2u /* buffer_bytes counts, and less is refused */

typedef struct {
    size_t size;           /* filled by oxy_link_options_init */
    uint32_t ring_bytes;   /* messages under way each way; a power of two, 4 KiB to 16 MiB */
    uint32_t flags;
    uint64_t buffer_bytes; /* for the buffers of each side */
    uint64_t max_message;  /* longest message this side takes */
    uint32_t spin_us;      /* how long a wait looks before it sleeps */
    uint32_t connect_timeout_ms;
} oxy_link_options;

#define OXY_LINK_PATH_SHARED 1
#define OXY_LINK_PATH_VSOCK 2

typedef struct {
    int path;
    uint64_t sent, received;
    uint64_t sent_bytes, received_bytes;
    uint64_t sleeps, wakes;
} oxy_link_stats;

/* The version of the library as text, and its interface in *abi unless that is NULL. Compare it
 * with OXY_LINK_ABI in a program that loads the library itself. */
const char *oxy_link_version(uint32_t *abi);

void oxy_link_options_init(oxy_link_options *options);
const char *oxy_link_last_error(void);

/* `peer` is "host" in a guest; on the host it is the name of a machine, or the path of its
 * link.sock. `options` may be NULL. */
int oxy_link_connect(const char *peer, const char *service, const oxy_link_options *options, oxy_link_connection **out);
int oxy_link_listen(const char *peer, const char *service, const oxy_link_options *options, oxy_link_listener **out);
int oxy_link_accept(const oxy_link_listener *listener, int64_t timeout_ms, oxy_link_connection **out);
/* Withdraws the service. Every oxy_link_accept that waits returns OXY_LINK_ENDED, on other
 * threads too, and so does every later one. */
int oxy_link_listener_close(const oxy_link_listener *listener);
void oxy_link_listener_free(oxy_link_listener *listener);

/* Bytes the library keeps for you: received messages and answers. Used again, they allocate
 * only when a message is longer than any before. */
oxy_link_bytes *oxy_link_bytes_new(void);
const void *oxy_link_bytes_data(const oxy_link_bytes *bytes);
size_t oxy_link_bytes_len(const oxy_link_bytes *bytes);
int oxy_link_bytes_append(oxy_link_bytes *bytes, const void *data, size_t len);
void oxy_link_bytes_free(oxy_link_bytes *bytes);

/* A send whose time is up before the other side took any of it changes nothing. One that is cut
 * off in the middle of a long message ends the connection. */
int oxy_link_send(const oxy_link_connection *connection, const void *data, size_t len, int64_t timeout_ms);
/* The next message. Bytes are in `into` and *buffer is NULL; a buffer is in *buffer, and
 * goes back to the other side with oxy_link_buffer_free. */
int oxy_link_recv(const oxy_link_connection *connection, int64_t timeout_ms, oxy_link_bytes *into, oxy_link_buffer **buffer);

/* Memory both sides reach. Fill it in place and send it: nothing is copied. The other side can
 * change a buffer while you read it; copy out what you have to trust, and check the copy. */
int oxy_link_alloc(const oxy_link_connection *connection, size_t len, int64_t timeout_ms, oxy_link_buffer **out);
void *oxy_link_buffer_data(oxy_link_buffer *buffer);
size_t oxy_link_buffer_len(const oxy_link_buffer *buffer);
/* Sends the first `len` bytes. The buffer is gone after this call, whatever it returns. */
int oxy_link_send_buffer(const oxy_link_connection *connection, oxy_link_buffer *buffer, size_t len, int64_t timeout_ms);
void oxy_link_buffer_free(oxy_link_buffer *buffer);
size_t oxy_link_buffer_space(const oxy_link_connection *connection);

/* Asks the other side and waits for its answer. When the service says no, the call returns
 * OXY_LINK_CALL_FAILED and oxy_link_last_error() has its words. */
int oxy_link_call(const oxy_link_connection *connection, const char *method, const void *data, size_t len, int64_t timeout_ms, oxy_link_bytes *reply);
/* Appends the answer to `reply` with oxy_link_bytes_append and returns 0, or appends the words
 * of an error and returns something else. */
typedef int (*oxy_link_handler)(void *user, const char *method, const void *data, size_t len, oxy_link_bytes *reply);
/* Answers one call; loop until it returns OXY_LINK_ENDED. The timeout is for the wait, and once
 * more for the answer to go out. An answer that does not is kept, the function returns
 * OXY_LINK_TIMEOUT, and the next oxy_link_serve_one or oxy_link_next_call sends it before it
 * waits, or oxy_link_flush. */
int oxy_link_serve_one(const oxy_link_connection *connection, int64_t timeout_ms, oxy_link_handler handler, void *user);

/* The same without a function of yours inside the library: take a call, and answer it whenever
 * and on whatever thread you like. A `failed` other than 0 makes `data` the words of an error.
 * The request is gone after oxy_link_answer, whatever that returns; the text and the data of
 * a request go with it. One that is freed without an answer tells the caller that there is none. */
int oxy_link_next_call(const oxy_link_connection *connection, int64_t timeout_ms, oxy_link_request **out);
const char *oxy_link_request_method(const oxy_link_request *request);
const void *oxy_link_request_data(const oxy_link_request *request);
size_t oxy_link_request_len(const oxy_link_request *request);
int oxy_link_answer(oxy_link_request *request, int failed, const void *data, size_t len, int64_t timeout_ms);
void oxy_link_request_free(oxy_link_request *request);
/* Sends the answers that did not go out in their time. */
int oxy_link_flush(const oxy_link_connection *connection, int64_t timeout_ms);

/* The functions that send, in turns, for programs that have to look at something else (a signal,
 * a flag) between two waits. When the time is up they return OXY_LINK_TIMEOUT and a task in *out:
 * go on with oxy_link_task_wait for as long as that returns OXY_LINK_TIMEOUT, then free it.
 * With any other result *out is NULL. What was given to the function stays valid and unchanged
 * until the task is freed. A task that is freed before it is over is given up like a send whose
 * time is up. */
int oxy_link_send_begin(const oxy_link_connection *connection, const void *data, size_t len, int64_t timeout_ms, oxy_link_task **out);
int oxy_link_send_buffer_begin(const oxy_link_connection *connection, oxy_link_buffer *buffer, size_t len, int64_t timeout_ms, oxy_link_task **out);
int oxy_link_call_begin(const oxy_link_connection *connection, const char *method, const void *data, size_t len, int64_t timeout_ms, oxy_link_bytes *reply, oxy_link_task **out);
int oxy_link_task_wait(oxy_link_task *task, int64_t timeout_ms);
void oxy_link_task_free(oxy_link_task *task);

int oxy_link_stats_get(const oxy_link_connection *connection, oxy_link_stats *stats);
/* Ends the connection; what was sent before still arrives. Every function that waits on it returns
 * OXY_LINK_ENDED, on other threads too. `why` may be NULL. */
int oxy_link_close(const oxy_link_connection *connection, const char *why);
void oxy_link_free(oxy_link_connection *connection);

#ifdef __cplusplus
}
#endif

#endif
