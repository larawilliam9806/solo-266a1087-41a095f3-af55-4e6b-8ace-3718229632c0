#!/usr/bin/env python3
"""End-to-end self-test for working-volume switching.

Drives the real Flask server over HTTP (not the in-process test client):

1. index page renders both working volumes with active/safe states;
2. a slow upload is in flight on work-a when the operator switches to
   work-b: the old volume reports "draining" even before files appear, the
   upload completes without any re-upload and the run stays on work-a;
3. new queries after the switch land on work-b;
4. switching to an unavailable standby is refused with a reason;
5. the server is stopped, the old volume is unmounted (directory removed),
   the server restarts keeping the switch decision, the previously published
   result still downloads from the independent results volume, and a new
   query runs with only the standby working volume present.

All data lives in a throwaway directory under the system temp folder.
"""

from __future__ import annotations

import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
from urllib.error import HTTPError

APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = int(os.environ.get("E2E_PORT", "8123"))
BASE = "http://127.0.0.1:%d" % PORT


class SlowReader:
    """File-like request body that blocks after the first chunk."""

    def __init__(self, data: bytes, gate: threading.Event,
                 release: threading.Event):
        self._data = data
        self._pos = 0
        self._gate = gate
        self._release = release
        self._first = True

    def read(self, size=-1):
        if self._first:
            self._first = False
            self._gate.set()
            if not self._release.wait(30):
                raise RuntimeError("test never released the upload")
        if self._pos >= len(self._data):
            return b""
        n = len(self._data) - self._pos
        if size and size > 0:
            n = min(n, size)
        part = self._data[self._pos:self._pos + n]
        self._pos += n
        time.sleep(0.003)
        return part


def multipart_body(fields: dict[str, str], files: dict[str, tuple[str, bytes]]):
    boundary = "----e2e%s" % uuid.uuid4().hex
    chunks = []
    for name, value in fields.items():
        chunks.append(("--%s\r\n" % boundary).encode())
        chunks.append(
            ('Content-Disposition: form-data; name="%s"\r\n\r\n' % name).encode()
        )
        chunks.append(value.encode())
        chunks.append(b"\r\n")
    for name, (filename, content) in files.items():
        chunks.append(("--%s\r\n" % boundary).encode())
        chunks.append(
            ('Content-Disposition: form-data; name="%s"; filename="%s"\r\n'
             % (name, filename)).encode()
        )
        chunks.append(b"Content-Type: text/csv\r\n\r\n")
        chunks.append(content)
        chunks.append(b"\r\n")
    chunks.append(("--%s--\r\n" % boundary).encode())
    return b"".join(chunks), boundary


def http_get(path: str):
    with urllib.request.urlopen(BASE + path, timeout=10) as resp:
        return resp.status, resp.read(), dict(resp.headers)


def http_post(path: str, body: bytes, content_type: str,
              reader=None):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)
    headers = {"Content-Type": content_type}
    if reader is None:
        headers["Content-Length"] = str(len(body))
        conn.request("POST", path, body=body, headers=headers)
    else:
        headers["Content-Length"] = str(len(body))
        conn.request("POST", path, body=reader, headers=headers)
    resp = conn.getresponse()
    data = resp.read()
    location = resp.getheader("Location")
    return resp.status, data, location


def wait_for_server(timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(BASE + "/volumes/status", timeout=2):
                return
        except (OSError, urllib.error.URLError):
            time.sleep(0.3)
    raise RuntimeError("server did not start")


def wait_run_done(location: str):
    for _ in range(200):
        status, data, _ = http_get(location + "?format=json")
        payload = json.loads(data)
        if payload["done"]:
            return payload
        time.sleep(0.1)
    raise RuntimeError("run never finished: %s" % location)


def volume_status():
    _, data, _ = http_get("/volumes/status")
    return json.loads(data)


def find(volumes, name):
    return next(v for v in volumes if v["name"] == name)


def start_server(env_extra=None):
    env = dict(os.environ)
    env.update(env_extra or {})
    proc = subprocess.Popen(
        [sys.executable, "app.py"],
        cwd=APP_DIR, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    try:
        wait_for_server()
    except Exception:
        out = proc.stdout.read().decode("utf-8", "replace") if proc.stdout else ""
        proc.kill()
        raise RuntimeError("startup failed:\n%s" % out)
    return proc


def main() -> int:
    root = tempfile.mkdtemp(prefix="joinlog-e2e-")
    work_a = os.path.join(root, "work-a")
    work_b = os.path.join(root, "work-b")
    results = os.path.join(root, "results")
    os.makedirs(os.path.join(work_a, "runs"))
    os.makedirs(os.path.join(work_b, "runs"))
    os.makedirs(results)
    env = {
        "JOINLOG_WORK_VOLUMES": os.pathsep.join([work_a, work_b]),
        "JOINLOG_RESULTS_DIR": results,
        "JOINLOG_VOLUME_STATE": os.path.join(results, ".volume-state.json"),
        "PORT": str(PORT),
    }
    checks = []

    def check(name, ok, detail=""):
        checks.append((name, ok, detail))
        print(("  PASS " if ok else "  FAIL ") + name + ((" — " + detail) if detail else ""))

    proc = None
    try:
        print("1) start server, inspect index page")
        proc = start_server(env)
        status, page, _ = http_get("/")
        check("index page returns 200", status == 200)
        check("page shows both working volumes",
              "工作卷1" in page.decode() and "工作卷2" in page.decode())
        st = volume_status()
        check("work-a starts active", find(st["volumes"], "work-0")["state"] == "active")
        check("work-b starts safe", find(st["volumes"], "work-1")["state"] == "safe")

        print("2) switch while an upload is in flight")
        entries = "".join("req-%d\n" % i for i in range(3000)).encode()
        upstream = "".join(
            "req-%d,inst-%d,200\n" % (i, i % 5) for i in range(3000)
        ).encode()
        body, boundary = multipart_body(
            {"memory_records": "4", "temp_mb": "64"},
            {"entries": ("entries.csv", entries),
             "upstream": ("upstream.csv", upstream)},
        )
        gate = threading.Event()
        release = threading.Event()
        outcome = {}

        def do_upload():
            try:
                outcome["result"] = http_post(
                    "/runs", body,
                    "multipart/form-data; boundary=%s" % boundary,
                    reader=SlowReader(body, gate, release),
                )
            except Exception as exc:  # noqa: BLE001
                outcome["error"] = repr(exc)

        thread = threading.Thread(target=do_upload)
        thread.start()
        assert gate.wait(15), "upload never started"
        code, page_bytes, _ = http_post_switch()
        check("switch during upload succeeds", code == 200,
              "HTTP %d" % code)
        st = volume_status()
        old = find(st["volumes"], "work-0")
        check("old volume drains while upload is in flight (no files needed)",
              old["state"] == "draining" and old["bound"] >= 1,
              "state=%s bound=%d" % (old["state"], old["bound"]))
        check("new volume is active", find(st["volumes"], "work-1")["state"] == "active")
        release.set()
        thread.join(40)
        check("upload thread finished", not thread.is_alive())
        if "error" in outcome:
            check("upload completed without re-upload", False, outcome["error"])
            return report(checks, root)
        up_status, _, location = outcome["result"]
        check("upload accepted (302)", up_status == 302, "HTTP %d" % up_status)
        run = wait_run_done(location)
        check("in-flight run succeeds on the old volume", run["error"] is None,
              run.get("error") or "")
        time.sleep(0.3)
        st = volume_status()
        check("old volume becomes safe after cleanup",
              find(st["volumes"], "work-0")["state"] == "safe")
        check("no run dirs left on either volume",
              os.listdir(os.path.join(work_a, "runs")) == []
              and os.listdir(os.path.join(work_b, "runs")) == [])

        print("3) a new query now lands on the standby volume")
        body2, boundary2 = multipart_body(
            {"memory_records": "10", "temp_mb": "64"},
            {"entries": ("e.csv", b"z\n"), "upstream": ("u.csv", b"z,gw,201\n")},
        )
        code, _, location2 = http_post(
            "/runs", body2, "multipart/form-data; boundary=%s" % boundary2
        )
        check("second query accepted", code == 302)
        run2 = wait_run_done(location2)
        check("second query succeeds", run2["error"] is None, run2.get("error") or "")
        _, first_result, _ = http_get("/results/latest")
        check("result downloadable from results volume", len(first_result) > 0)

        print("4) switching to an unavailable standby is refused")
        # Active is work-b here, so work-a is the standby target. Drop its
        # execute bit: without it the directory cannot be entered and the
        # non-root app user cannot write there, so the volume probe fails.
        os.chmod(work_a, 0o444)
        try:
            code, page_bytes, _ = http_post_switch(target="work-0")
            page_text = page_bytes.decode()
            check("refused with HTTP 409", code == 409, "HTTP %d" % code)
            check("page explains the reason and keeps the active volume",
                  "不可用" in page_text and "没有写权限" in page_text
                  and volume_status()["active"] == "work-1")
        finally:
            os.chmod(work_a, 0o755)

        print("5) restart after unmounting the old volume, then query again")
        proc.terminate()
        proc.wait(timeout=15)
        proc = None
        shutil.rmtree(work_a)  # simulate physically unmounting work-a
        proc = start_server(env)
        st = volume_status()
        check("switch decision survives restart", st["active"] == "work-1")
        old = find(st["volumes"], "work-0")
        check("unmounted old volume shown unavailable",
              old["state"] == "unavailable" and old["reason"] == "挂载点不存在")
        _, downloaded, _ = http_get("/results/latest")
        check("published result still downloads without the old volume",
              downloaded == first_result)
        body3, boundary3 = multipart_body(
            {"memory_records": "10", "temp_mb": "64"},
            {"entries": ("e.csv", b"only-standby\n"),
             "upstream": ("u.csv", b"only-standby,gw,202\n")},
        )
        code, _, location3 = http_post(
            "/runs", body3, "multipart/form-data; boundary=%s" % boundary3
        )
        check("new query accepted with only standby mounted", code == 302)
        run3 = wait_run_done(location3)
        check("new query succeeds on standby-only setup",
              run3["error"] is None, run3.get("error") or "")
        check("standby run cleaned up",
              os.listdir(os.path.join(work_b, "runs")) == [])
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        shutil.rmtree(root, ignore_errors=True)

    return report(checks, root)


def http_post_switch(target=None):
    form = {} if target is None else {"target": target}
    body, boundary = multipart_body(form, {})
    return http_post("/volumes/switch", body,
                     "multipart/form-data; boundary=%s" % boundary)


def report(checks, root):
    failed = [name for name, ok, _ in checks if not ok]
    print("\n%d/%d checks passed" % (len(checks) - len(failed), len(checks)))
    if failed:
        print("FAILED: %s" % ", ".join(failed))
        return 1
    print("ALL E2E CHECKS PASSED (temp root %s removed)" % root)
    return 0


if __name__ == "__main__":
    sys.exit(main())
