"""Tests for working-volume switching, draining and restart behaviour."""

import io
import os
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app  # noqa: E402


def make_two_volume_app(tmp_path, create_volumes=True):
    results = tmp_path / "results"
    work_a = tmp_path / "work-a"
    work_b = tmp_path / "work-b"
    state = results / ".volume-state.json"
    # In production the mount points exist (Docker mounts them); tests that
    # want to simulate an unmounted volume rename/remove them afterwards.
    if create_volumes:
        (work_a / "runs").mkdir(parents=True, exist_ok=True)
        (work_b / "runs").mkdir(parents=True, exist_ok=True)
    results.mkdir(parents=True, exist_ok=True)
    os.environ["JOINLOG_WORK_VOLUMES"] = os.pathsep.join([str(work_a), str(work_b)])
    os.environ["JOINLOG_RESULTS_DIR"] = str(results)
    os.environ["JOINLOG_VOLUME_STATE"] = str(state)
    # Keep the environment set until create_app() has read it; only then
    # restore it so parallel tests do not see another test's configuration.
    application = create_app(str(tmp_path / "data"))
    for key in ("JOINLOG_WORK_VOLUMES", "JOINLOG_RESULTS_DIR",
                "JOINLOG_VOLUME_STATE"):
        os.environ.pop(key, None)
    application.config.update(TESTING=True)
    return application, work_a, work_b, results, state


@pytest.fixture()
def client(tmp_path):
    application, work_a, work_b, results, state = make_two_volume_app(tmp_path)
    with application.test_client() as c:
        c.app = application
        c.work_a = work_a
        c.work_b = work_b
        c.results = results
        c.state = state
        yield c


def upload_pair(client, entries, upstream, memory="10", temp_mb="64"):
    return client.post(
        "/runs",
        data={
            "memory_records": memory,
            "temp_mb": temp_mb,
            "entries": (io.BytesIO(entries.encode("utf-8")), "entries.csv"),
            "upstream": (io.BytesIO(upstream.encode("utf-8")), "upstream.csv"),
        },
        content_type="multipart/form-data",
        follow_redirects=False,
    )


def wait_done(client, location):
    status_url = location + "?format=json"
    for _ in range(300):
        res = client.get(status_url)
        if res.status_code != 200:
            return res
        data = res.get_json()
        if data["done"]:
            return data
        time.sleep(0.02)
    raise AssertionError("run did not finish")


def volume_by_name(client, name):
    status = client.get("/volumes/status").get_json()
    return next(v for v in status["volumes"] if v["name"] == name)


def test_initial_status_and_switch_redirects_new_runs(client):
    assert volume_by_name(client, "work-0")["state"] == "active"
    assert volume_by_name(client, "work-1")["state"] == "safe"

    res = client.post("/volumes/switch", data={"target": "work-1"})
    assert res.status_code == 200
    assert "已切换" in res.get_data(as_text=True)
    assert volume_by_name(client, "work-0")["state"] == "safe"
    assert volume_by_name(client, "work-1")["state"] == "active"

    run = upload_pair(client, "a\n", "a,i,200\n")
    data = wait_done(client, run.headers["Location"])
    assert data["error"] is None
    # New run landed on the standby volume and cleaned up after itself.
    assert (client.work_b / "runs").exists()
    assert os.listdir(client.work_a / "runs") == []
    assert os.listdir(client.work_b / "runs") == []
    assert volume_by_name(client, "work-0")["state"] == "safe"


def test_switch_decision_persists_across_app_restart(tmp_path):
    application, work_a, work_b, results, state = make_two_volume_app(tmp_path)
    with application.test_client() as c:
        c.post("/volumes/switch", data={"target": "work-1"})
    assert "work-1" in state.read_text(encoding="utf-8")

    # Simulate a restart: build a brand-new app over the same directories.
    restarted, *_ = make_two_volume_app(tmp_path, create_volumes=False)
    with restarted.test_client() as c:
        status = c.get("/volumes/status").get_json()
        assert status["active"] == "work-1"
        assert next(v for v in status["volumes"] if v["name"] == "work-1")["active"]


def test_switch_to_unavailable_standby_is_refused_with_reason(tmp_path):
    application, work_a, work_b, results, state = make_two_volume_app(tmp_path)
    # A missing mount point: the standby cannot accept writes.
    work_b.rename(tmp_path / "work-b-gone")
    with application.test_client() as c:
        res = c.post("/volumes/switch", data={"target": "work-1"})
        assert res.status_code == 409
        page = res.get_data(as_text=True)
        assert "不可用" in page and "挂载点不存在" in page
        status = c.get("/volumes/status").get_json()
        assert status["active"] == "work-0"
        standby = next(v for v in status["volumes"] if v["name"] == "work-1")
        assert standby["state"] == "unavailable"

        # New queries still go to the original volume.
        run = upload_pair(c, "a\n", "a,i,200\n")
        data = wait_done(c, run.headers["Location"])
        assert data["error"] is None
        assert os.listdir(work_a / "runs") == []


def test_startup_falls_back_when_persisted_active_volume_is_missing(tmp_path):
    application, work_a, work_b, results, state = make_two_volume_app(tmp_path)
    with application.test_client() as c:
        c.post("/volumes/switch", data={"target": "work-1"})
    # The chosen active volume disappears before the restart.
    work_b.rename(tmp_path / "work-b-gone")

    restarted, *_ = make_two_volume_app(tmp_path, create_volumes=False)
    with restarted.test_client() as c:
        status = c.get("/volumes/status").get_json()
        assert status["active"] == "work-0"
        assert status["notice"] and "自动改用" in status["notice"]


def test_switch_mid_upload_keeps_inflight_run_on_old_volume(client):
    import werkzeug.test

    entries = "".join("req-%d\n" % i for i in range(4000))
    upstream_payload = "".join(
        "req-%d,inst-%d,200\n" % (i, i % 7) for i in range(4000)
    )
    blocker = threading.Event()
    proceed = threading.Event()

    class SlowStream:
        """Wrap an already-encoded request body and block after first read."""

        def __init__(self, raw: bytes):
            self._buf = raw
            self._pos = 0
            self._first = True

        def read(self, size=-1):
            if self._first:
                self._first = False
                blocker.set()
                if not proceed.wait(10):
                    raise RuntimeError("switch never happened")
            if self._pos >= len(self._buf):
                return b""
            n = len(self._buf) - self._pos
            if size and size > 0:
                n = min(n, size, 8192)
            part = self._buf[self._pos:self._pos + n]
            self._pos += n
            time.sleep(0.002)
            return part

    # Encode the multipart body eagerly (fast), then hand the app a slow
    # wsgi.input: Werkzeug parses lazily inside the view, which has already
    # bound the run to the active volume before the first byte is consumed.
    builder = werkzeug.test.EnvironBuilder(
        path="/runs",
        method="POST",
        data={
            "memory_records": "4",
            "temp_mb": "64",
            "entries": (io.BytesIO(entries.encode("utf-8")), "entries.csv"),
            "upstream": (io.BytesIO(upstream_payload.encode("utf-8")),
                         "upstream.csv"),
        },
    )
    base_environ = builder.get_environ()
    raw_body = base_environ["wsgi.input"].read()
    base_environ["wsgi.input"] = SlowStream(raw_body)
    base_environ["CONTENT_LENGTH"] = str(len(raw_body))

    captured = {}

    def start_response(status, headers, exc_info=None):
        captured["status"] = status
        captured["headers"] = headers

    def raw_request():
        environ = dict(base_environ)
        environ["wsgi.errors"] = io.StringIO()
        captured["body"] = b"".join(
            client.app.wsgi_app(environ, start_response)
        )

    thread = threading.Thread(target=raw_request)
    thread.start()
    try:
        assert blocker.wait(10)
        # The upload is in flight on work-0: switch while bytes still arrive.
        res = client.post("/volumes/switch", data={"target": "work-1"})
        assert res.status_code == 200
        assert volume_by_name(client, "work-0")["state"] == "draining"
    finally:
        proceed.set()
    thread.join(20)
    assert not thread.is_alive(), "upload thread still running"
    assert captured["status"].startswith("302"), captured.get("status")

    location = dict(captured["headers"])["Location"]
    data = wait_done(client, location)
    assert data["error"] is None
    # The in-flight run never had to be re-uploaded and stayed on work-0;
    # both volumes end up clean once the worker finishes.
    assert os.listdir(client.work_a / "runs") == []
    assert os.listdir(client.work_b / "runs") == []
    assert volume_by_name(client, "work-0")["state"] == "safe"
    assert client.get("/volumes/status").get_json()["active"] == "work-1"


def test_draining_then_safe_and_residual_reporting(tmp_path):
    application, work_a, work_b, results, state = make_two_volume_app(tmp_path)
    manager = application.config["VOLUME_MANAGER"]
    with application.test_client() as c:
        # Simulate an accepted run bound to the first volume.
        volume = manager.bind("run-bound")
        assert volume.name == "work-0"
        c.post("/volumes/switch", data={"target": "work-1"})
        old = volume_by_name(c, "work-0")
        assert old["state"] == "draining"
        # "Even with no files visible" -> still draining.
        assert os.listdir(work_a / "runs") == []

        manager.release("run-bound", "work-0")
        assert volume_by_name(c, "work-0")["state"] == "safe"

        # A leftover run directory (cleanup failure / crash) means residual.
        leftover = work_a / "runs" / "dead-run"
        leftover.mkdir(parents=True)
        (leftover / "index.sqlite").write_bytes(b"x" * 1234)
        old = volume_by_name(c, "work-0")
        assert old["state"] == "residual"
        assert old["leftover_dirs"] == 1
        assert old["leftover_bytes"] >= 1234


def test_results_volume_is_independent_of_working_volumes(client):
    run = upload_pair(client, "a\nb\n", "a,i,200\n")
    data = wait_done(client, run.headers["Location"])
    assert data["error"] is None
    # The published result sits under the dedicated results directory.
    published = list((client.results).glob("result-*.csv"))
    assert len(published) == 1
    download = client.get("/results/latest")
    assert download.status_code == 200
    assert download.data == published[0].read_bytes()


def test_standby_only_restart_still_serves_queries(tmp_path):
    # First life: both volumes mounted, switch to the standby and publish.
    application, work_a, work_b, results, state = make_two_volume_app(tmp_path)
    with application.test_client() as c:
        c.post("/volumes/switch", data={"target": "work-1"})
        run = upload_pair(c, "a\n", "a,i,200\n")
        first = wait_done(c, run.headers["Location"])
        assert first["error"] is None
        old_download = c.get("/results/latest").data

    # "Unmount" the old working volume before restarting.
    work_a.rename(tmp_path / "work-a-unmounted")

    # Second life: only the standby working volume + results are present.
    restarted, *_ = make_two_volume_app(tmp_path, create_volumes=False)
    with restarted.test_client() as c:
        status = c.get("/volumes/status").get_json()
        assert status["active"] == "work-1"
        # The previously published result still downloads.
        assert c.get("/results/latest").data == old_download
        # New queries work with only the standby mounted.
        run = upload_pair(c, "x\n", "x,gw,201\n")
        data = wait_done(c, run.headers["Location"])
        assert data["error"] is None
        assert os.listdir(work_b / "runs") == []
