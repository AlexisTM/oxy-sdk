# SPDX-License-Identifier: MIT
"""Both ends in Python over the stand-in of `examples/pair.rs`, without a virtual machine.

    cargo build --lib --examples && python3 python/tests/test_oxy_link.py

`OXY_LINK_LIB` and `OXY_LINK_PAIR` name another library and another stand-in.
"""

import array
import gc
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SDK = os.path.dirname(os.path.dirname(HERE))
TARGET = os.path.join(os.environ.get("CARGO_TARGET_DIR") or os.path.join(SDK, "target"), "debug")
os.environ.setdefault("OXY_LINK_LIB", os.path.join(TARGET, "liboxy_link.so"))
sys.path.insert(0, os.path.join(SDK, "python"))

import oxy_link  # noqa: E402

try:
    import numpy
except ImportError:
    numpy = None

SOON = 10


def setUpModule():
    global folder, pair, peer
    folder = tempfile.TemporaryDirectory(prefix="oxl-py-")
    program = os.environ.get("OXY_LINK_PAIR") or os.path.join(TARGET, "examples", "pair")
    pair = subprocess.Popen([program, folder.name], stdout=subprocess.PIPE, text=True)
    pair.stdout.readline()
    os.environ["OXY_LINK_SOCKET"] = os.path.join(folder.name, "guest.sock")
    peer = os.path.join(folder.name, "host.sock")


def tearDownModule():
    pair.kill()
    pair.wait()
    pair.stdout.close()
    folder.cleanup()


names = iter(range(10**6))


def joined(**options):
    """A connection from the host and the end its service in the guest got."""
    name = f"py{next(names)}"
    got = []
    with oxy_link.listen("host", name) as l:
        t = threading.Thread(target=lambda: got.append(l.accept(SOON)))
        t.start()
        a = oxy_link.connect(peer, name, **options)
        t.join()
    return a, got[0]


def both_paths(test):
    def run(self):
        for vsock in (False, True):
            with self.subTest(vsock=vsock):
                test(self, vsock)

    return run


class Links(unittest.TestCase):
    def soon(self, f, *args):
        """Runs `f` on a thread; gives what it returned or raised."""
        out = []

        def run():
            try:
                out.append(f(*args))
            except BaseException as e:
                out.append(e)

        t = threading.Thread(target=run, daemon=True)
        t.start()

        def result(within=SOON):
            t.join(within)
            self.assertFalse(t.is_alive(), "it still waits")
            return out[0]

        return result

    def interrupted(self, f):
        """Ctrl-C while `f` waits on the main thread."""
        timer = threading.Timer(0.3, os.kill, [os.getpid(), signal.SIGINT])
        timer.start()
        began = time.monotonic()
        with self.assertRaises(KeyboardInterrupt):
            f()
        self.assertLess(time.monotonic() - began, 2)
        timer.join()

    @both_paths
    def test_messages_buffers_and_calls(self, vsock):
        a, b = joined(buffers=1 << 20, vsock=vsock)
        self.assertEqual(a.stats().path, "vsock" if vsock else "shared")
        with self.assertRaises(TimeoutError):
            a.recv(timeout=0.3)
        data = bytes(range(256)) * 20000
        got = self.soon(b.recv, SOON)
        a.send(memoryview(bytearray(data)))
        self.assertEqual(got(), data)
        x = a.alloc(1000)
        x.view[:800].cast("d")[:] = memoryview(array.array("d", range(100)))
        a.send_buffer(x, 800)
        y = b.recv(timeout=SOON)
        self.assertEqual(len(y), 800)
        self.assertEqual(y.view.cast("d")[99], 99)
        self.assertEqual(bytes(y)[:8], bytes(8))
        served = self.soon(b.serve, lambda method, data: {"double": data * 2}[method])
        self.assertEqual(a.call("double", b"ab", timeout=SOON), b"abab")
        with self.assertRaisesRegex(oxy_link.CallFailed, "gone"):
            a.call("gone", timeout=SOON)
        a.close("enough")
        self.assertIsNone(served())
        with self.assertRaisesRegex(oxy_link.Ended, "enough"):
            b.recv()

    def test_names_that_cannot_be_and_nobody_offers(self):
        with self.assertRaises(oxy_link.Invalid):
            oxy_link.connect(peer, "no name")
        with self.assertRaises(oxy_link.Refused):
            oxy_link.connect(peer, "nobody")
        with self.assertRaises(oxy_link.Unreachable):
            oxy_link.connect("/none", "x")

    def test_closing_a_listener_while_another_thread_accepts(self):
        for _ in range(20):
            l = oxy_link.listen("host", "closing")
            waits = [self.soon(l.accept) for _ in range(2)] + [self.soon(list, l)]
            time.sleep(0.01)
            l.close()
            for w in waits[:2]:
                self.assertIsInstance(w(), oxy_link.Ended)
            self.assertEqual(waits[2](), [], "a loop over a closed listener is over")
            with self.assertRaises(oxy_link.Ended):
                l.accept()
            l.close()
            del l

    @both_paths
    def test_closing_a_connection_while_other_threads_use_it(self, vsock):
        a, b = joined(vsock=vsock)
        waits = [self.soon(a.recv), self.soon(a.serve_one, lambda m, d: d), self.soon(a.send, bytes(8 << 20))]
        time.sleep(0.1)
        a.close()
        for w in waits:
            self.assertIsInstance(w(2), oxy_link.Ended)
        del b

    @both_paths
    def test_a_buffer_that_was_let_go_is_not_read(self, vsock):
        a, b = joined(vsock=vsock)
        for let_go in (oxy_link.Buffer.release, a.send_buffer):
            x = a.alloc(64)
            view, whole = x.view, memoryview(x)
            x[0] = 7
            let_go(x)
            for use in (lambda: x.view, lambda: bytes(x), lambda: x[0], lambda: x.__setitem__(0, 1), lambda: list(x), lambda: a.send_buffer(x)):
                self.assertRaises(oxy_link.Invalid, use)
            # A view that `view` gave ends too; one made around it is memory that still is there.
            self.assertRaises(ValueError, lambda: view[0])
            self.assertEqual(len(whole), 64)
            whole.tobytes()
            del whole
            x.release()
        y = b.recv(SOON)
        self.assertEqual(y[0], 7)

    @unittest.skipUnless(numpy, "no NumPy")
    @both_paths
    def test_arrays_look_at_the_memory_itself_and_never_at_memory_that_is_gone(self, vsock):
        a, b = joined(vsock=vsock)
        x = a.alloc(800)
        numpy.frombuffer(x, "<f8")[:] = numpy.arange(100)
        late = numpy.frombuffer(x.view, "<f8")
        a.send_buffer(x)
        y = b.recv(SOON)
        seen = numpy.frombuffer(y, "<f8")
        del y
        gc.collect()
        self.assertEqual(seen.sum(), 4950)
        b.close()
        del a, b, x
        gc.collect()
        # The connections are closed and only the arrays are left.
        late.sum(), seen.sum()

    @both_paths
    def test_ctrl_c_is_seen_by_every_wait(self, vsock):
        a, b = joined(vsock=vsock, buffers=1 << 20)
        self.interrupted(a.recv)
        self.interrupted(lambda: a.call("nobody answers"))
        self.interrupted(lambda: a.serve_one(lambda m, d: b""))
        # Whole messages until nothing goes, so that none is left half out.
        if not vsock:
            for size in (1000, 0):
                try:
                    while True:
                        a.send(bytes(size), timeout=0.01)
                except oxy_link.Timeout:
                    pass
            x = a.alloc(10)
            self.interrupted(lambda: a.send_buffer(x))
            self.interrupted(lambda: a.send(bytes(1000)))
            self.assertEqual(b.recv(SOON), bytes(1000), "the connection goes on")
            while True:
                try:
                    b.recv(0.1)
                except oxy_link.Timeout:
                    break
            a.send(b"on")
            self.assertEqual(b.recv(SOON), b"on")
        self.interrupted(lambda: a.send(bytes(16 << 20)))
        with self.assertRaisesRegex(oxy_link.Ended, "could not be finished"):
            a.send(b"x")

    @both_paths
    def test_a_slow_reader_gets_everything_once(self, vsock):
        a, b = joined(vsock=vsock)
        data = os.urandom(3 << 20)

        def read():
            time.sleep(0.5)
            return b.recv(SOON), b.recv(SOON)

        got = self.soon(read)
        a.send(data)
        a.send(b"next")
        self.assertEqual(got(), (data, b"next"))

    def test_what_a_handler_raises(self):
        a, b = joined()

        def raises(error):
            def handler(method, data):
                raise error

            return handler

        for error in (KeyboardInterrupt(), SystemExit(3), GeneratorExit()):
            asked = self.soon(a.call, "x", b"", SOON)
            with self.assertRaises(type(error)):
                b.serve_one(raises(error), SOON)
            answer = asked()
            self.assertIsInstance(answer, oxy_link.CallFailed)
            self.assertIn("interrupted", str(answer))
        asked = self.soon(a.call, "x", b"", SOON)
        b.serve_one(raises(ValueError("no such thing")), SOON)
        self.assertEqual(str(asked()), "no such thing")
        asked = self.soon(a.call, "x", b"", SOON)
        b.serve_one(lambda m, d: "text is no bytes", SOON)
        self.assertIsInstance(asked(), oxy_link.CallFailed)
        # Ctrl-C while the handler runs.
        asked = self.soon(a.call, "x", b"", SOON)
        self.interrupted(lambda: b.serve_one(lambda m, d: time.sleep(5)))
        self.assertIsInstance(asked(), oxy_link.CallFailed)

    @both_paths
    def test_an_answer_that_is_late_is_kept(self, vsock):
        a, b = joined(vsock=vsock)
        big, calls = os.urandom(3 << 20), []
        with self.assertRaises(oxy_link.Timeout):
            a.call("given up", timeout=0)
        b.serve_one(lambda m, d: b"")

        def handler(method, data):
            calls.append(method)
            return big

        # The caller asks, and reads only later.
        lib, at = oxy_link._lib, oxy_link._Pointer(oxy_link._lib.oxy_link_task_free)
        reply = oxy_link._Bytes()
        self.assertEqual(lib.oxy_link_call_begin(a._handle, b"big", None, 0, 0, reply.handle, oxy_link._c.byref(at.at)), 1)
        began = time.monotonic()
        with self.assertRaises(oxy_link.Timeout):
            b.serve_one(handler, timeout=0.4)
        self.assertLess(time.monotonic() - began, 2)
        served = self.soon(b.serve_one, handler, 3)
        self.assertEqual(lib.oxy_link_task_wait(at.at, 10000), 0)
        self.assertEqual(reply.get(), big)
        self.assertIsInstance(served(), oxy_link.Timeout, "the late answer went out, and nobody asked again")
        self.assertEqual(calls, ["big"])


class Versions(unittest.TestCase):
    def load(self, path):
        code = "import oxy_link; print(oxy_link.library_version())"
        env = {**os.environ, "OXY_LINK_LIB": path, "PYTHONPATH": os.path.join(SDK, "python")}
        return subprocess.run([sys.executable, "-B", "-c", code], env=env, capture_output=True, text=True)

    def library(self, source):
        path = os.path.join(folder.name, f"lib{next(names)}.so")
        try:
            subprocess.run(["cc", "-shared", "-fPIC", "-x", "c", "-", "-o", path], input=source, text=True, check=True)
        except FileNotFoundError:
            self.skipTest("no C compiler")
        return path

    def test_a_library_that_does_not_fit_is_refused_in_words(self):
        other = self.library('const char *oxy_link_version(unsigned *abi) { if (abi) *abi = 999; return "9.9.9"; }')
        old = self.library("int oxy_link_connect(void) { return 0; }")
        for path, words in ((other, "is version 9.9.9 with interface 999"), (old, "older than this package"), ("/none.so", "cargo build --release")):
            r = self.load(path)
            self.assertNotEqual(r.returncode, 0)
            self.assertRegex(r.stderr.strip().splitlines()[-1], "ImportError: .*" + re.escape(words))

    def test_the_library_and_the_header_have_the_same_interface(self):
        r = self.load(os.environ["OXY_LINK_LIB"])
        self.assertEqual(r.returncode, 0, r.stderr)
        with open(os.path.join(SDK, "include", "oxy_link.h")) as f:
            header = f.read()
        abi = int(re.search(r"#define OXY_LINK_ABI (\d+)u", header)[1])
        self.assertEqual((oxy_link._ABI, oxy_link.library_version()), (abi, (oxy_link.__version__, abi)))
        declared = set(re.findall(r"\boxy_link_(\w+)\(", header))
        used = {name for name, _, _ in oxy_link._functions()}
        self.assertLessEqual(used, declared)


def structures():
    """The structures as this package has them, for the test that compares all three languages."""
    for name, s in (("oxy_link_options", oxy_link._Options), ("oxy_link_stats", oxy_link._Stats)):
        print(name, oxy_link._c.sizeof(s))
        for field, _ in s._fields_:
            f = getattr(s, field)
            print(f"{name}.{field}", f.offset, f.size)


if __name__ == "__main__":
    if sys.argv[1:] == ["structures"]:
        structures()
    else:
        unittest.main()
