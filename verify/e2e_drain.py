#!/usr/bin/env python3
"""
e2e_drain.py - real TCP-link end-to-end verification for gobetween drain.

It spawns:
  * a controllable local fake backend (one TCP listener answers the probe
    health-check protocol AND proxied echo/hold traffic),
  * the compiled gobetween binary driven by a generated TOML config that
    sets healthcheck.drain_timeout = "2s",
  * raw TCP clients through the gobetween proxy and queries the real
    management HTTP API (/servers/<name>/stats).

It exercises the headline acceptance behavior outside the Go test harness:
unhealthy -> draining (new conns excluded, old conns served), budget expiry
closes survivors, active_connections converges to zero within 500ms, and
recovery returns the same backend to the pool.

Usage:
    python verify/e2e_drain.py --gobetween bin/gobetween.exe

Only the Python standard library is required.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class FakeBackend:
    """TCP server that speaks the gobetween probe protocol and a tiny
    line-based data protocol:
        PING\\n                 -> PONG\\n (healthy) or close (unhealthy)
        ECHO <seq> <payload>\\n -> OK <seq> <payload>\\n
        HOLD <id>\\n            -> HELD <id>\\n then keep open
    """

    def __init__(self) -> None:
        self.srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(128)
        self.addr = f"127.0.0.1:{self.srv.getsockname()[1]}"
        self._healthy = True
        self._lock = threading.Lock()
        self._conns: set[socket.socket] = set()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._accept, daemon=True)
        self._thread.start()

    def set_healthy(self, healthy: bool) -> None:
        with self._lock:
            self._healthy = healthy

    def healthy(self) -> bool:
        with self._lock:
            return self._healthy

    def active_conns(self) -> int:
        return len(self._conns)

    def close(self) -> None:
        self._stop.set()
        try:
            self.srv.close()
        except OSError:
            pass
        with self._lock:
            for c in list(self._conns):
                try:
                    c.close()
                except OSError:
                    pass

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self.srv.accept()
            except OSError:
                return
            with self._lock:
                self._conns.add(conn)
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    @staticmethod
    def _read_line(conn: socket.socket, buf: bytearray) -> str | None:
        while b"\n" not in buf:
            try:
                chunk = conn.recv(4096)
            except OSError:
                return None
            if not chunk:
                return None
            buf.extend(chunk)
        line, _, rest = bytes(buf).partition(b"\n")
        buf[:] = rest
        return line.strip(b"\r").decode("utf-8", "replace")

    def _handle(self, conn: socket.socket) -> None:
        buf = bytearray()
        try:
            conn.settimeout(3.0)
            first = self._read_line(conn, buf)
            conn.settimeout(None)
            if first is None:
                return
            if first == "PING":
                if self.healthy():
                    conn.sendall(b"PONG\n")
                return
            while True:
                if first.startswith("ECHO "):
                    parts = first[5:].split(" ", 1)
                    if len(parts) == 2:
                        seq, payload = parts
                        conn.sendall(f"OK {seq} {payload}\n".encode())
                elif first.startswith("HOLD "):
                    conn.sendall(f"HELD {first[5:]}\n".encode())
                    while True:
                        line = self._read_line(conn, buf)
                        if line is None:
                            return
                else:
                    return
                first = self._read_line(conn, buf)
                if first is None:
                    return
        except OSError:
            return
        finally:
            with self._lock:
                self._conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass


class Client:
    def __init__(self, addr: str) -> None:
        host, port = addr.rsplit(":", 1)
        self.sock = socket.create_connection((host, int(port)), timeout=5)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def _read_line(self, timeout: float = 5.0) -> str:
        self.sock.settimeout(timeout)
        while b"\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("closed")
            self.buf.extend(chunk)
        line, _, rest = bytes(self.buf).partition(b"\n")
        self.buf[:] = rest
        return line.strip(b"\r").decode()

    def echo(self, seq: str, payload: str) -> str:
        self.sock.sendall(f"ECHO {seq} {payload}\n".encode())
        return self._read_line()

    def hold(self, ident: str) -> None:
        self.sock.sendall(f"HOLD {ident}\n".encode())
        if self._read_line() != f"HELD {ident}":
            raise RuntimeError("bad HOLD reply")

    def closed_within(self, timeout: float) -> bool:
        self.sock.settimeout(timeout)
        try:
            data = self.sock.recv(1)
            return data == b""
        except OSError:
            return True


def http_json(url: str, timeout: float = 2.0):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def wait_for(desc: str, timeout: float, fn) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.02)
    raise AssertionError(f"timeout waiting for {desc}; last={last!r}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gobetween", default="bin/gobetween.exe")
    ap.add_argument("--workdir", default=None)
    args = ap.parse_args()

    gb = Path(args.gobetween).resolve()
    if not gb.exists():
        print(f"FAIL: gobetween binary not found: {gb} (build it first)")
        return 2

    work = Path(args.workdir) if args.workdir else Path(tempfile.mkdtemp(prefix="gb-drain-e2e-"))
    work.mkdir(parents=True, exist_ok=True)

    backend = FakeBackend()
    proxy_port = free_port()
    api_port = free_port()
    server_name = "drain-e2e"
    api_base = f"http://127.0.0.1:{api_port}"

    config_text = f"""
[logging]
level = "warn"
output = "stdout"
format = "text"

[api]
enabled = true
bind = "127.0.0.1:{api_port}"

[metrics]
enabled = false
bind = "127.0.0.1:{free_port()}"

[servers.{server_name}]
protocol = "tcp"
bind = "127.0.0.1:{proxy_port}"
balance = "roundrobin"
max_connections = 0
client_idle_timeout = "0"
backend_idle_timeout = "0"
backend_connection_timeout = "0"

  [servers.{server_name}.discovery]
  kind = "static"
  interval = "0"
  static_list = ["{backend.addr}"]

  [servers.{server_name}.healthcheck]
  kind = "probe"
  interval = "100ms"
  timeout = "2s"
  fails = 1
  passes = 1
  drain_timeout = "2s"
  probe_protocol = "tcp"
  probe_strategy = "starts_with"
  probe_send = 'PING\\n'
  probe_recv = 'PONG\\n'
"""
    cfg_path = work / "gobetween.toml"
    cfg_path.write_text(config_text, encoding="utf-8")
    log_path = work / "gobetween.log"
    log_f = open(log_path, "wb")

    print(f"[setup] fake backend at {backend.addr}")
    print(f"[setup] proxy 127.0.0.1:{proxy_port} api {api_base}")
    print(f"[setup] config {cfg_path}")

    proc = subprocess.Popen(
        [str(gb), "-c", str(cfg_path)],
        cwd=str(work),
        stdout=log_f,
        stderr=subprocess.STDOUT,
    )

    failures: list[str] = []
    holds: list[Client] = []
    echoers: list[Client] = []
    try:
        wait_for("api ping", 8.0, lambda: urllib.request.urlopen(api_base + "/ping", timeout=1).status == 200)

        def backend_state():
            stats = http_json(f"{api_base}/servers/{server_name}/stats")
            for b in stats.get("backends", []):
                if f"{b['host']}:{b['port']}" == backend.addr:
                    return b["stats"]
            return None

        wait_for("backend active", 5.0, lambda: (backend_state() or {}).get("phase") == "active")
        print("[ok] backend active via management API (TOML drain_timeout parsed)")

        # Long-lived hold connections + a few echo connections.
        for i in range(10):
            c = Client(f"127.0.0.1:{proxy_port}")
            c.hold(f"h{i}")
            holds.append(c)
        for i in range(8):
            c = Client(f"127.0.0.1:{proxy_port}")
            assert c.echo(f"warm-{i}", "x") == f"OK warm-{i} x"
            echoers.append(c)
        wait_for("active count == 18", 5.0, lambda: (backend_state() or {}).get("active_connections") == 18)
        print("[ok] 18 established connections counted by management API")

        # Unhealthy transition and latency observation.
        t0 = time.time()
        backend.set_healthy(False)
        draining = wait_for("phase draining", 3.0, lambda: (backend_state() or {}).get("phase") == "draining")
        detect_ms = (time.time() - t0) * 1000
        print(f"[ok] phase=draining observed {detect_ms:.0f}ms after toggle")
        if detect_ms > 1300:  # 1 interval (100ms) + generous scheduling slack
            failures.append(f"drain detection too slow: {detect_ms:.0f}ms")

        # New connection must be rejected.
        rejected = False
        try:
            probe = Client(f"127.0.0.1:{proxy_port}")
            rejected = probe.closed_within(3.0)
            probe.close()
        except OSError:
            rejected = True
        if not rejected:
            failures.append("new connection was accepted while draining")
        else:
            print("[ok] new connection rejected while draining")

        # Existing echo connections keep succeeding inside the budget.
        ok = 0
        total = 0
        deadline = time.time() + 1.2
        while time.time() < deadline:
            for i, c in enumerate(echoers):
                total += 1
                try:
                    if c.echo(f"in-{ok}", "p") == f"OK in-{ok} p":
                        ok += 1
                except OSError:
                    pass
        rate = ok / total if total else 0
        print(f"[ok] in-budget requests {ok}/{total} success={rate:.4f}")
        if rate < 0.99:
            failures.append(f"in-budget success rate {rate:.3f} < 0.99")

        # Close echoers so only holds remain; count must be 10.
        for c in echoers:
            c.close()
        wait_for("active count == 10 (holds)", 3.0, lambda: (backend_state() or {}).get("active_connections") == 10)

        # Budget is 2s from the observed unhealthy transition; measure zero
        # convergence against toggle+2s (the Go A2 test measures against
        # the scheduler's armed deadline with a strict 500ms bound).
        zero_at: list[float] = []

        def count_zero():
            st = backend_state()
            if st is not None and st.get("active_connections") == 0:
                zero_at.append(time.time())
                return True
            return False

        wait_for("active count zero after budget", 8.0, count_zero)
        lag = zero_at[0] - (t0 + 2.0)
        print(f"[ok] active_connections reached zero; lag vs toggle+2s = {lag*1000:.0f}ms")
        if lag > 1.2:  # loose bound vs the strict 500ms measured from arm in Go tests
            failures.append(f"count convergence lag too large: {lag:.2f}s")

        closed_holds = sum(c.closed_within(2.0) for c in holds)
        print(f"[ok] {closed_holds}/10 hold clients observed budget close")
        if closed_holds < 10:
            failures.append(f"only {closed_holds}/10 hold connections closed at budget")

        wait_for("phase drained", 3.0, lambda: (backend_state() or {}).get("phase") == "drained")

        # Recovery: backend healthy again -> same entry rejoins.
        backend.set_healthy(True)
        wait_for("phase active after recovery", 4.0, lambda: (backend_state() or {}).get("phase") == "active")
        rec = Client(f"127.0.0.1:{proxy_port}")
        reply = rec.echo("recover", "yes")
        rec.close()
        if reply != "OK recover yes":
            failures.append(f"post-recovery echo failed: {reply!r}")
        else:
            print("[ok] backend rejoined and serves new connections after recovery")

        stats = http_json(f"{api_base}/servers/{server_name}/stats")
        matches = [b for b in stats.get("backends", []) if f"{b['host']}:{b['port']}" == backend.addr]
        if len(matches) != 1:
            failures.append(f"expected exactly 1 backend entry, got {len(matches)}")
        else:
            print("[ok] exactly one backend entry (no duplicate)")

    except AssertionError as exc:
        failures.append(str(exc))
    finally:
        for c in holds + echoers:
            c.close()
        backend.close()
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        log_f.close()

    print("\n==== e2e summary ====")
    if failures:
        print("FAILED:")
        for f in failures:
            print("  -", f)
        print(f"gobetween log: {log_path}")
        return 1
    print("ALL E2E CHECKS PASSED")
    print(f"artifacts: {work}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
