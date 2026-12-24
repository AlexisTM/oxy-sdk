# SPDX-License-Identifier: MIT
"""Frames from one program to another through shared memory, then a question about them.

`frames.py serve PEER` on one side, `frames.py send PEER` on the other. PEER is `host` in a guest
and the machine's name on the host.
"""

import sys

import oxy_link

FRAMES, SIZE = 30, 1920 * 1080


def serve(peer):
    with oxy_link.listen(peer, "frames") as listener:
        print("ready", flush=True)
        for c in listener:
            try:
                receive(c)
            except oxy_link.LinkError as e:
                print(e, file=sys.stderr)


def receive(c):
    count = total = 0
    while True:
        m = c.recv()
        if isinstance(m, bytes):
            break
        # The frame itself, not a copy. The sender has the room back at `release`.
        count, total = count + 1, total + len(m)
        assert m.view[0] == m.view[len(m) - 1]
        m.release()
    c.serve_one(lambda method, data: f"{count} frames, {total} bytes".encode())


def send(peer):
    with oxy_link.connect(peer, "frames", buffers=4 * SIZE) as c:
        for i in range(FRAMES):
            # Waits while the other side still has every buffer.
            frame = c.alloc(SIZE)
            frame.view[:] = bytes([i]) * SIZE
            c.send_buffer(frame)
        c.send(b"end")
        print(c.call("summary", timeout=10).decode(), "over", c.stats().path)


if __name__ == "__main__":
    {"serve": serve, "send": send}[sys.argv[1]](sys.argv[2])
