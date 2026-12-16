import http.client
import json
import os
import signal
import socket
import subprocess
import tempfile
import time
import unittest
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode


def request(port, method, route, params=None, body=None):
    if params:
        route += "?" + urlencode(params)
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    try:
        connection.request(method, route, body=body)
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def wait_for(predicate, seconds=6):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("Timed out waiting for condition")


@contextmanager
def server(directory, flush=262144, crash_key=None, crash_publish=False):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = os.environ.copy()
    if crash_key:
        env["LSM_STOP_ON_KEY"] = crash_key
    if crash_publish:
        env["LSM_STOP_AFTER_PUBLISH"] = "1"
    binary = "build/kv-crash-test" if crash_key or crash_publish else "build/kv"
    process = subprocess.Popen([binary, directory, "serve", str(port), str(flush)], env=env)

    def ready():
        if process.poll() is not None:
            raise AssertionError("Server exited early")
        try:
            return request(port, "GET", "/healthz")[0] == 200
        except OSError:
            return False

    try:
        wait_for(ready)
        yield process, port
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=4)


def scan(port, **params):
    status, body = request(port, "GET", "/scan", params)
    if status != 200:
        raise AssertionError(body)
    return [(bytes.fromhex(row["key_hex"]), bytes.fromhex(row["value_hex"]))
            for row in json.loads(body)["items"]]


def wait_until_stopped(process):
    def stopped():
        pid, status = os.waitpid(process.pid, os.WUNTRACED | os.WNOHANG)
        if not pid:
            return False
        if not os.WIFSTOPPED(status):
            process.returncode = os.waitstatus_to_exitcode(status)
            raise AssertionError("Server exited before reaching crash point")
        if os.WSTOPSIG(status) != signal.SIGSTOP:
            raise AssertionError("Unexpected stop signal")
        return True

    wait_for(stopped)


class LsmTests(unittest.TestCase):
    def test_cli_get_put_delete_and_range(self):
        with tempfile.TemporaryDirectory() as directory:
            def cli(*args):
                return subprocess.run(["build/kv", directory, *args], capture_output=True)

            self.assertEqual(cli("put", "b", "beta").returncode, 0)
            self.assertEqual(cli("put", "a", "alpha").returncode, 0)
            self.assertEqual(cli("get", "a").stdout, b"alpha")
            result = cli("scan", "a", "b", "20")
            self.assertEqual(json.loads(result.stdout)["items"], [{"key_hex": "61", "value_hex": "616c706861"}])
            self.assertEqual(cli("delete", "a").returncode, 0)
            self.assertEqual(cli("get", "a").returncode, 1)

    def test_flush_compaction_tombstones_and_ranges(self):
        with tempfile.TemporaryDirectory() as directory:
            with server(directory, flush=1) as (_, port):
                self.assertEqual(request(port, "PUT", "/kv", {"key": "a"}, b"first")[0], 204)
                self.assertEqual(request(port, "PUT", "/kv", {"key": "b"}, b"stale")[0], 204)
                self.assertEqual(request(port, "PUT", "/kv", {"key": "c"}, b"\x00\xff")[0], 204)
                self.assertEqual(request(port, "DELETE", "/kv", {"key": "b"})[0], 204)
                wait_for(lambda: [path.name for path in Path(directory).glob("sst-*")] == ["sst-5"])
                self.assertEqual(request(port, "GET", "/kv", {"key": "b"})[0], 404)
                self.assertEqual(request(port, "PUT", "/kv", {"key": "a"}, b"new")[0], 204)
                self.assertEqual(scan(port, start="a", limit=1), [(b"a", b"new")])
                self.assertEqual(scan(port, after="a", end="d"), [(b"c", b"\x00\xff")])
                self.assertEqual(request(port, "GET", "/scan", {"limit": 0})[0], 400)
                locked = subprocess.run(["build/kv", directory, "get", "a"], capture_output=True)
                self.assertEqual(locked.returncode, 2)
            with server(directory) as (_, port):
                self.assertEqual(scan(port), [(b"a", b"new"), (b"c", b"\x00\xff")])
                self.assertEqual(request(port, "GET", "/kv", {"key": "c"}), (200, b"\x00\xff"))

    def test_kill_mid_wal_frame_and_recover(self):
        with tempfile.TemporaryDirectory() as directory:
            wal = Path(directory) / "wal"
            with server(directory, crash_key="interrupted") as (process, port):
                self.assertEqual(request(port, "PUT", "/kv", {"key": "stable"}, b"committed")[0], 204)
                checkpoint = wal.stat().st_size
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
                try:
                    connection.request("PUT", "/kv?key=interrupted", body=b"second" * 30)
                    wait_until_stopped(process)
                    self.assertGreater(wal.stat().st_size, checkpoint)
                    process.kill()
                    process.wait(timeout=4)
                    with self.assertRaises(OSError):
                        connection.getresponse()
                finally:
                    connection.close()
            with server(directory) as (_, port):
                self.assertEqual(wal.stat().st_size, checkpoint)
                self.assertEqual(request(port, "GET", "/kv", {"key": "stable"}), (200, b"committed"))
                self.assertEqual(request(port, "GET", "/kv", {"key": "interrupted"})[0], 404)
                self.assertEqual(request(port, "PUT", "/kv", {"key": "resumed"}, b"new")[0], 204)
            with server(directory) as (_, port):
                self.assertEqual(scan(port), [(b"resumed", b"new"), (b"stable", b"committed")])


    def test_kill_after_sstable_publish_before_wal_truncate(self):
        with tempfile.TemporaryDirectory() as directory:
            with server(directory, flush=160, crash_publish=True) as (process, port):
                self.assertEqual(request(port, "PUT", "/kv", {"key": "key"}, b"old")[0], 204)
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
                try:
                    connection.request("PUT", "/kv?key=key", body=b"x" * 180)
                    wait_until_stopped(process)
                    self.assertTrue((Path(directory) / "sst-1").is_file())
                    self.assertGreater((Path(directory) / "wal").stat().st_size, 0)
                    process.kill()
                    process.wait(timeout=4)
                    with self.assertRaises(OSError):
                        connection.getresponse()
                finally:
                    connection.close()
            with server(directory) as (_, port):
                self.assertEqual(scan(port), [(b"key", b"x" * 180)])
                self.assertEqual(request(port, "DELETE", "/kv", {"key": "key"})[0], 204)
            with server(directory) as (_, port):
                self.assertEqual(scan(port), [])


if __name__ == "__main__":
    unittest.main()
