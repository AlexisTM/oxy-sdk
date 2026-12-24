# SPDX-License-Identifier: MIT
"""Programs in a guest and on the host that talk over shared memory.

``connect`` and ``listen`` are the same on both sides: the other side is called ``"host"`` in a
guest, and by the machine's name on the host. A buffer supports the buffer protocol, so
``numpy.frombuffer(buffer, dtype)`` works on the shared memory itself, without a copy.

The library is ``liboxy_link.so``: beside this package, where the system finds libraries, or
where ``OXY_LINK_LIB`` says.

A buffer that was sent or released is no longer yours. ``view``, ``bytes()`` and indexing say so
with ``Invalid``, but Python cannot take back what already looks at the memory: a NumPy array, or
a ``memoryview`` made from the buffer or cast from its ``view``, still reads and writes it, and the
other side may use it for something else by then. Such an array never reaches memory that is gone.
"""

from __future__ import annotations

import ctypes as _c
import functools as _functools
import os as _os
import time as _time
import weakref as _weakref
from typing import Callable, Iterator, NamedTuple, Optional, Tuple, Union

__all__ = [
    "connect", "listen", "Connection", "Listener", "Buffer", "Stats", "LinkError", "Timeout",
    "Ended", "Refused", "Unreachable", "TooLarge", "Unread", "CallFailed", "Invalid", "library_version",
]

__version__ = "0.2.0"
# The C interface this package was written for: OXY_LINK_ABI of the header.
_ABI = 1


class LinkError(Exception):
    """Anything that goes wrong on a link; the message says what."""


class Timeout(LinkError, TimeoutError):
    pass


class Ended(LinkError, ConnectionError):
    """The connection is over. The message says which side ended it and why."""


class Refused(LinkError):
    pass


class Unreachable(LinkError, ConnectionError):
    """No such machine, it does not run, or its link is off."""


class TooLarge(LinkError, ValueError):
    pass


class Unread(LinkError):
    """Messages of another kind have to be received first."""


class CallFailed(LinkError):
    """The service answered a call with this error."""


class Invalid(LinkError, ValueError):
    pass


_ERRORS = {1: Timeout, 2: Ended, 3: Refused, 4: Unreachable, 5: TooLarge, 6: Unread, 7: CallFailed, 8: Invalid}
# A wait in the library does not see Ctrl-C, so a long one is cut into turns.
_TURN_MS = 200


class _Options(_c.Structure):
    _fields_ = [
        ("size", _c.c_size_t), ("ring_bytes", _c.c_uint32), ("flags", _c.c_uint32), ("buffer_bytes", _c.c_uint64),
        ("max_message", _c.c_uint64), ("spin_us", _c.c_uint32), ("connect_timeout_ms", _c.c_uint32),
    ]


class _Stats(_c.Structure):
    _fields_ = [("path", _c.c_int)] + [(n, _c.c_uint64) for n in ("sent", "received", "sent_bytes", "received_bytes", "sleeps", "wakes")]


class Stats(NamedTuple):
    path: str
    """``"shared"`` or ``"vsock"``."""
    sent: int
    received: int
    sent_bytes: int
    received_bytes: int
    sleeps: int
    wakes: int


def _open(path: str) -> _c.CDLL:
    """Loads the library, and refuses one whose interface is another."""
    try:
        lib = _c.CDLL(path)
    except OSError as e:
        raise ImportError(
            f"cannot load {path}: {e}. Build it with `cargo build --release` in oxy-sdk, then say where it is with "
            "OXY_LINK_LIB or put it beside this package"
        ) from None
    if not hasattr(lib, "oxy_link_version"):
        raise ImportError(f"{path} is older than this package ({__version__}): it does not say its version. Install the two from one release")
    abi = _c.c_uint32()
    lib.oxy_link_version.restype, lib.oxy_link_version.argtypes = _c.c_char_p, [_c.c_void_p]
    version = lib.oxy_link_version(_c.byref(abi)).decode()
    if abi.value != _ABI:
        raise ImportError(f"{path} is version {version} with interface {abi.value}; this package ({__version__}) needs interface {_ABI}. Install the two from one release")
    return lib


def _functions():
    p, s, n, t, i = _c.c_void_p, _c.c_char_p, _c.c_size_t, _c.c_int64, _c.c_int
    return [
        ("options_init", None, [p]), ("last_error", s, []), ("connect", i, [s, s, p, p]), ("listen", i, [s, s, p, p]),
        ("accept", i, [p, t, p]), ("listener_close", i, [p]), ("listener_free", None, [p]), ("bytes_new", p, []),
        ("bytes_data", p, [p]), ("bytes_len", n, [p]), ("bytes_free", None, [p]), ("recv", i, [p, t, p, p]),
        ("alloc", i, [p, n, t, p]), ("buffer_data", p, [p]), ("buffer_len", n, [p]), ("buffer_free", None, [p]),
        ("buffer_space", n, [p]), ("send_begin", i, [p, p, n, t, p]), ("send_buffer_begin", i, [p, p, n, t, p]),
        ("call_begin", i, [p, s, p, n, t, p, p]), ("task_wait", i, [p, t]), ("task_free", None, [p]),
        ("next_call", i, [p, t, p]), ("request_method", s, [p]), ("request_data", p, [p]), ("request_len", n, [p]),
        ("answer", i, [p, i, p, n, t]), ("request_free", None, [p]), ("flush", i, [p, t]), ("stats_get", i, [p, p]),
        ("close", i, [p, s]), ("free", None, [p]),
    ]


def _load() -> _c.CDLL:
    beside = _os.path.join(_os.path.dirname(__file__), "liboxy_link.so")
    lib = _open(_os.environ.get("OXY_LINK_LIB") or (beside if _os.path.exists(beside) else "liboxy_link.so"))
    for name, result, args in _functions():
        f = getattr(lib, "oxy_link_" + name)
        f.restype, f.argtypes = result, args
    return lib


_lib = _load()


def library_version() -> Tuple[str, int]:
    """Version of the library, and the number of its interface."""
    abi = _c.c_uint32()
    return _lib.oxy_link_version(_c.byref(abi)).decode(), abi.value


def _check(code: int) -> None:
    if code:
        raise _ERRORS.get(code, LinkError)((_lib.oxy_link_last_error() or b"").decode("utf-8", "replace"))


def _ms(timeout: Optional[float]) -> int:
    return -1 if timeout is None else max(0, int(timeout * 1000 + 0.999))


def _turns(timeout: Optional[float], step: Callable[[int], int], again: Optional[Callable[[int], int]] = None) -> None:
    """Runs ``step`` with a part of the time, then ``again`` with more of it until that is done."""
    end = None if timeout is None else _time.monotonic() + timeout
    while True:
        left = _TURN_MS if end is None else max(0, int((end - _time.monotonic()) * 1000 + 0.999))
        code = step(min(left, _TURN_MS))
        if code != 1 or left <= _TURN_MS and end is not None:
            return _check(code)
        step = again or step


class _Pointer:
    """Something the library made for us, freed with this whatever interrupts us."""

    def __init__(self, free) -> None:
        self.at, self._free = _c.c_void_p(), free

    def take(self) -> Optional[int]:
        value, self.at.value = self.at.value, None
        return value

    def free(self) -> None:
        value = self.take()
        if value:
            self._free(value)

    __del__ = free


def _task(timeout: Optional[float], begin: Callable[[int, object], int]) -> None:
    """A send or a call in turns, given up when anything is raised between two of them."""
    task = _Pointer(_lib.oxy_link_task_free)
    try:
        _turns(timeout, lambda ms: begin(ms, _c.byref(task.at)), lambda ms: _lib.oxy_link_task_wait(task.at, ms))
    finally:
        task.free()


def _borrow(data) -> tuple:
    """Address and length of any object with the buffer protocol, and what keeps them valid."""
    if isinstance(data, bytes):
        return _c.cast(_c.c_char_p(data), _c.c_void_p), len(data), data
    view = memoryview(data)
    if not view.c_contiguous:
        raise Invalid("the data does not lie in one piece")
    if view.nbytes == 0:
        return None, 0, view
    if view.readonly:
        copy = view.tobytes()
        return _c.cast(_c.c_char_p(copy), _c.c_void_p), len(copy), copy
    whole = (_c.c_char * view.nbytes).from_buffer(view)
    return _c.cast(whole, _c.c_void_p), view.nbytes, whole


class _InPlace:
    """What a ``Buffer`` can do beside being an array of bytes in the shared memory."""

    _live = False
    _handle = None
    _connection = None
    _views = ()

    def _mine(self) -> None:
        if not self._live:
            raise Invalid("the buffer was sent or released before")

    @property
    def view(self) -> memoryview:
        """The bytes as a ``memoryview`` to read and write, until the buffer is sent or released."""
        self._mine()
        view = memoryview(self).cast("B")
        self._views = [v for v in self._views if v() is not None] + [_weakref.ref(view)]
        return view

    def __bytes__(self) -> bytes:
        return self.view.tobytes()

    def __getitem__(self, at):
        self._mine()
        return super().__getitem__(at)

    def __setitem__(self, at, value) -> None:
        self._mine()
        super().__setitem__(at, value)

    def _let_go(self) -> Optional[int]:
        """Ends the use of the memory here; gives the library's handle to whoever sends or frees it."""
        self._live = False
        for view in self._views:
            view = view()
            if view is not None:
                try:
                    view.release()
                except BufferError:
                    pass  # An array looks at it.
        self._views = ()
        handle, self._handle = self._handle, None
        return handle

    def release(self) -> None:
        """Gives the buffer back now rather than when nothing refers to it."""
        handle = self._let_go()
        if handle:
            _lib.oxy_link_buffer_free(handle)

    def __enter__(self):
        return self

    def __exit__(self, *_) -> None:
        self.release()

    def __del__(self) -> None:
        self.release()


Buffer = _InPlace


@_functools.lru_cache(maxsize=256)
def _array(size: int) -> type:
    return type("Buffer", (_InPlace, _c.c_ubyte * size), {})


def _buffer(connection: "Connection", pointer: _Pointer) -> Buffer:
    handle = pointer.at.value
    data, size = _lib.oxy_link_buffer_data(handle), _lib.oxy_link_buffer_len(handle)
    if size and connection._shared:
        # The connection keeps the memory mapped for as long as anything looks at the buffer.
        b = _array(size).from_address(data)
        b._connection = connection
        b._handle = pointer.take()
    else:
        # Without shared memory the library frees its bytes, so the array has its own.
        b = _array(size)()
        if size:
            _c.memmove(b, data, size)
        pointer.free()
    b._live = True
    return b


def _options(ring, buffers, max_message, spin, connect_timeout, vsock) -> _Options:
    o = _Options()
    _lib.oxy_link_options_init(_c.byref(o))
    if ring is not None:
        o.ring_bytes = ring
    if buffers is not None:
        o.buffer_bytes = buffers
        o.flags |= 2
    if max_message is not None:
        o.max_message = max_message
    if spin is not None:
        o.spin_us = int(spin * 1e6)
    if connect_timeout is not None:
        o.connect_timeout_ms = _ms(connect_timeout)
    if vsock:
        o.flags |= 1
    return o


def connect(
    peer: str, service: str, *, ring: Optional[int] = None, buffers: Optional[int] = None, max_message: Optional[int] = None,
    spin: Optional[float] = None, timeout: Optional[float] = None, vsock: bool = False,
) -> "Connection":
    """Connects to ``service`` on ``peer``: ``"host"`` in a guest, a machine's name on the host.

    ``ring`` and ``buffers`` are bytes for messages and for buffers in each direction, ``spin`` the
    seconds a wait looks before it sleeps, ``timeout`` how long connecting may take (10 seconds
    unless given; Ctrl-C is seen after it), ``vsock`` leaves the shared memory alone.
    """
    out = _Pointer(_lib.oxy_link_free)
    o = _options(ring, buffers, max_message, spin, timeout, vsock)
    _check(_lib.oxy_link_connect(peer.encode(), service.encode(), _c.byref(o), _c.byref(out.at)))
    return Connection(out.take())


def listen(peer: str, service: str, *, max_message: Optional[int] = None, spin: Optional[float] = None, vsock: bool = False) -> "Listener":
    """Offers ``service`` to programs of ``peer``."""
    out = _Pointer(_lib.oxy_link_listener_free)
    o = _options(None, None, max_message, spin, None, vsock)
    _check(_lib.oxy_link_listen(peer.encode(), service.encode(), _c.byref(o), _c.byref(out.at)))
    return Listener(out.take())


class Listener:
    """A service on offer; iterate over it for its connections, until it is closed."""

    _handle = None
    _closed = False

    def __init__(self, handle: int) -> None:
        self._handle = handle

    def accept(self, timeout: Optional[float] = None) -> "Connection":
        out = _Pointer(_lib.oxy_link_free)
        _turns(timeout, lambda ms: _lib.oxy_link_accept(self._handle, ms, _c.byref(out.at)))
        return Connection(out.take())

    def __iter__(self) -> Iterator["Connection"]:
        while True:
            try:
                c = self.accept()
            except Ended:
                if self._closed:
                    return
                raise
            yield c

    def close(self) -> None:
        """Withdraws the service. An ``accept`` that waits, on any thread, raises ``Ended``."""
        self._closed = True
        _check(_lib.oxy_link_listener_close(self._handle))

    def __enter__(self) -> "Listener":
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def __del__(self) -> None:
        # Only here: a thread inside a method has a reference to this.
        handle, self._handle = self._handle, None
        if handle:
            _lib.oxy_link_listener_free(handle)


class _Bytes:
    handle = None

    def __init__(self) -> None:
        self.handle = _lib.oxy_link_bytes_new()

    def get(self) -> bytes:
        return _c.string_at(_lib.oxy_link_bytes_data(self.handle), _lib.oxy_link_bytes_len(self.handle))

    def __del__(self) -> None:
        if self.handle:
            _lib.oxy_link_bytes_free(self.handle)


class Connection:
    """One connection; the same methods on both sides, from any thread.

    Ctrl-C and other signals are seen while any of them waits. One that interrupts a long message
    half way ends the connection, since the other side has a part of it.
    """

    _handle = None

    def __init__(self, handle: int) -> None:
        self._handle = handle
        self._shared = self.stats().path == "shared"

    def send(self, data, timeout: Optional[float] = None) -> None:
        """Copies ``data``, any object with the buffer protocol, to the other side."""
        at, size, _keep = _borrow(data)
        _task(timeout, lambda ms, out: _lib.oxy_link_send_begin(self._handle, at, size, ms, out))

    def recv(self, timeout: Optional[float] = None) -> Union[bytes, Buffer]:
        """The next message: ``bytes``, or a ``Buffer`` that is the shared memory itself."""
        into, out = _Bytes(), _Pointer(_lib.oxy_link_buffer_free)
        _turns(timeout, lambda ms: _lib.oxy_link_recv(self._handle, ms, into.handle, _c.byref(out.at)))
        return _buffer(self, out) if out.at.value else into.get()

    def _alloc(self, size: int, timeout: Optional[float]) -> _Pointer:
        out = _Pointer(_lib.oxy_link_buffer_free)
        _turns(timeout, lambda ms: _lib.oxy_link_alloc(self._handle, size, ms, _c.byref(out.at)))
        return out

    def alloc(self, size: int, timeout: Optional[float] = None) -> Buffer:
        """Shared memory to fill in place and hand over with ``send_buffer``."""
        return _buffer(self, self._alloc(size, timeout))

    def send_buffer(self, buffer: Buffer, size: Optional[int] = None, timeout: Optional[float] = None) -> None:
        """Hands over the first ``size`` bytes of a buffer of ``alloc``. It is not yours any more
        after this, also when it raises."""
        buffer._mine()
        size = len(buffer) if size is None else size
        if not 0 <= size <= len(buffer):
            raise Invalid("more bytes than the buffer has")
        out = _Pointer(_lib.oxy_link_buffer_free)
        out.at.value = buffer._let_go()
        if not out.at.value:
            # It has no shared memory: its bytes go as a buffer of the library.
            out = self._alloc(size, timeout)
            if size:
                _c.memmove(_lib.oxy_link_buffer_data(out.at), buffer, size)
        _task(timeout, lambda ms, task: _lib.oxy_link_send_buffer_begin(self._handle, out.take(), size, ms, task))

    @property
    def buffer_space(self) -> int:
        """Most bytes one buffer can have."""
        return _lib.oxy_link_buffer_space(self._handle)

    def call(self, method: str, data=b"", timeout: Optional[float] = None) -> bytes:
        """Asks the other side's ``serve`` and waits for the answer."""
        at, size, _keep = _borrow(data)
        name, reply = method.encode(), _Bytes()
        _task(timeout, lambda ms, out: _lib.oxy_link_call_begin(self._handle, name, at, size, ms, reply.handle, out))
        return reply.get()

    def _answer(self, request: _Pointer, failed: int, data, timeout: Optional[float]) -> None:
        at, size, _keep = _borrow(data)
        # The library keeps what does not go out in the first turn.
        _turns(timeout, lambda ms: _lib.oxy_link_answer(request.take(), failed, at, size, ms), lambda ms: _lib.oxy_link_flush(self._handle, ms))

    def serve_one(self, handler: Callable[[str, bytes], Optional[bytes]], timeout: Optional[float] = None) -> None:
        """Answers one call with ``handler(method, data)``.

        An ``Exception`` of the handler becomes the caller's ``CallFailed``. ``KeyboardInterrupt``,
        ``SystemExit`` and the like do so too, and are raised here as well. ``timeout`` is for the
        wait, and once more for the answer to go out; one that does not is kept and goes out with
        the next ``serve_one``.
        """
        request = _Pointer(_lib.oxy_link_request_free)
        try:
            _turns(timeout, lambda ms: _lib.oxy_link_next_call(self._handle, ms, _c.byref(request.at)))
            method = _lib.oxy_link_request_method(request.at).decode()
            data = _c.string_at(_lib.oxy_link_request_data(request.at), _lib.oxy_link_request_len(request.at))
            try:
                answer = handler(method, data)
                answer = b"" if answer is None else answer
                _borrow(answer)
            except Exception as e:
                return self._answer(request, 1, (str(e) or type(e).__name__).encode("utf-8", "replace"), timeout)
            except BaseException as e:
                try:
                    self._answer(request, 1, f"the service was interrupted: {type(e).__name__}".encode(), 1.0)
                except LinkError:
                    pass
                raise
            self._answer(request, 0, answer, timeout)
        finally:
            # One without an answer tells the caller so.
            request.free()

    def serve(self, handler: Callable[[str, bytes], Optional[bytes]]) -> None:
        """Answers calls until the connection ends."""
        while True:
            try:
                self.serve_one(handler)
            except Ended:
                return

    def stats(self) -> Stats:
        s = _Stats()
        _check(_lib.oxy_link_stats_get(self._handle, _c.byref(s)))
        return Stats({1: "shared", 2: "vsock"}.get(s.path, "?"), s.sent, s.received, s.sent_bytes, s.received_bytes, s.sleeps, s.wakes)

    def close(self, why: str = "done") -> None:
        """Ends the connection. What was sent before still arrives; whatever waits here, on any
        thread, raises ``Ended``."""
        _check(_lib.oxy_link_close(self._handle, why.encode()))

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def __del__(self) -> None:
        # Only here: a thread inside a method has a reference to this.
        handle, self._handle = self._handle, None
        if handle:
            _lib.oxy_link_free(handle)
