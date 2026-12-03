"""Working-volume switching for maintenance windows.

Two (or more) independent working volumes hold per-run uploads and temporary
data (the run directories under ``<volume>/runs``).  The *active* volume
receives every newly accepted query; switching only changes where **new**
queries land.

Lifecycle guarantees implemented here
--------------------------------------
* A run is *bound* to a volume the moment its upload is accepted, before any
  byte is written.  Runs already accepted keep using their bound volume even
  after a switch, and hold that (now old) volume in the ``draining`` state
  until the worker releases the binding -- whether or not files are currently
  visible on the volume.
* A non-active volume is reported as:

  - ``draining``  -- one or more bound runs may still be reading/writing it;
  - ``residual``  -- no bound runs remain, but run directories are still on
    the volume (cleanup failed or the process was interrupted);
  - ``safe``      -- no bindings and no run directories: safe to unmount;
  - ``unavailable`` -- the mount point is missing, read-only, out of space...

* The choice of active volume is persisted as a small JSON file on the
  always-mounted results volume, so a restart keeps the switch decision.
* When the persisted active volume is unusable at startup, the manager falls
  back to the first available standby and records a notice for the UI; if no
  volume is usable it raises, rather than silently writing somewhere else.
"""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass

from joinlog import dir_size, human_bytes


@dataclass(frozen=True)
class WorkVolume:
    name: str
    label: str
    root: str

    @property
    def runs_dir(self) -> str:
        return os.path.join(self.root, "runs")


@dataclass(frozen=True)
class Probe:
    ok: bool
    reason: str | None = None


def probe_volume(root: str, write_check: bool = True) -> Probe:
    """Check that a volume mount point is present and writable.

    ``write_check`` skips the create/read/delete probe file so the status
    poller can run cheap checks without constantly touching the volume.
    """
    if not os.path.exists(root):
        return Probe(False, "挂载点不存在")
    if not os.path.isdir(root):
        return Probe(False, "挂载点不是目录")
    if not os.access(root, os.W_OK | os.X_OK):
        return Probe(False, "没有写权限（可能被只读挂载）")
    try:
        stat = os.statvfs(root)
        if stat.f_bavail <= 0:
            return Probe(False, "卷上没有可用空间")
    except OSError:
        pass
    if not write_check:
        return Probe(True)
    probe_path = os.path.join(root, ".write-probe")
    try:
        with open(probe_path, "wb") as fh:
            fh.write(b"probe")
        with open(probe_path, "rb") as fh:
            if fh.read() != b"probe":
                return Probe(False, "写入后读回的内容不一致")
        os.remove(probe_path)
    except OSError as exc:
        reason = os.strerror(exc.errno) if exc.errno else str(exc)
        return Probe(False, "读写探测失败：%s" % reason)
    return Probe(True)


# Human-readable state names used by the UI.
STATE_TEXT = {
    "active": "接收新查询（当前）",
    "draining": "等待读写结束",
    "residual": "残留暂存，需清理",
    "safe": "可卸载",
    "unavailable": "不可用",
}


class VolumeManager:
    """Owns the active-volume decision, run bindings and drain state."""

    def __init__(self, volumes: list[WorkVolume], state_path: str) -> None:
        if not volumes:
            raise ValueError("至少需要一个工作卷")
        self.volumes: list[WorkVolume] = list(volumes)
        self.state_path = state_path
        self._lock = threading.RLock()
        self._by_name: dict[str, WorkVolume] = {v.name: v for v in self.volumes}
        self._bound: dict[str, set[str]] = {v.name: set() for v in self.volumes}
        self._available: dict[str, Probe] = {
            v.name: probe_volume(v.root) for v in self.volumes
        }
        # A notice meant for the web UI (e.g. automatic fallback at startup).
        self.notice: str | None = None
        self._active_name = self._load_active()
        self._bootstrap_active()

    # -- persistence --------------------------------------------------------
    def _load_active(self) -> str:
        try:
            with open(self.state_path, "r", encoding="utf-8") as fh:
                name = json.load(fh).get("active")
        except (OSError, ValueError):
            name = None
        if isinstance(name, str) and name in self._by_name:
            return name
        return self.volumes[0].name

    def _persist_locked(self) -> None:
        os.makedirs(os.path.dirname(self.state_path), exist_ok=True)
        tmp = self.state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "active": self._active_name,
                    "updated": time.strftime("%Y-%m-%d %H:%M:%S"),
                },
                fh,
                ensure_ascii=False,
                indent=2,
            )
        os.replace(tmp, self.state_path)

    def _bootstrap_active(self) -> None:
        """Make sure the active volume is usable; fall back once if not."""
        active = self._by_name[self._active_name]
        if self._available[active.name].ok:
            return
        candidate = next(
            (
                v
                for v in self.volumes
                if v.name != active.name and self._available[v.name].ok
            ),
            None,
        )
        if candidate is None:
            raise RuntimeError(
                "当前工作卷 %s 不可用（%s），且没有可用的备用工作卷"
                % (active.name, self._available[active.name].reason)
            )
        self.notice = (
            "启动时当前工作卷 %s 不可用：%s；已自动改用 %s 接收新查询。"
            % (active.label, self._available[active.name].reason, candidate.label)
        )
        self._active_name = candidate.name
        self._persist_locked()

    # -- accessors ----------------------------------------------------------
    @property
    def active(self) -> WorkVolume:
        with self._lock:
            return self._by_name[self._active_name]

    def get(self, name: str) -> WorkVolume:
        return self._by_name[name]

    # -- run bindings -------------------------------------------------------
    def bind(self, run_id: str, volume_name: str | None = None) -> WorkVolume:
        """Record that a run (upload accepted) occupies a volume."""
        with self._lock:
            name = volume_name or self._active_name
            self._bound[name].add(run_id)
            return self._by_name[name]

    def release(self, run_id: str, volume_name: str) -> None:
        with self._lock:
            self._bound.get(volume_name, set()).discard(run_id)

    # -- switching ----------------------------------------------------------
    def switch(self, target_name: str | None = None) -> tuple[bool, str]:
        """Switch new queries to the standby volume.

        Returns ``(ok, message)``.  On failure the active volume is unchanged
        and the message explains why.
        """
        with self._lock:
            current = self._by_name[self._active_name]
            if target_name is None:
                target = next(
                    (v for v in self.volumes if v.name != current.name), None
                )
            else:
                target = self._by_name.get(target_name)
            if target is None:
                return False, "没有可切换的备用工作卷，继续使用 %s 接收新查询。" % current.label

            # Re-probe: the switch decision must reflect the volume as it is
            # now, not how it looked at process start.
            probe = probe_volume(target.root)
            self._available[target.name] = probe
            if not probe.ok:
                return False, (
                    "备用工作卷 %s 不可用：%s；继续使用 %s 接收新查询。"
                    % (target.label, probe.reason, current.label)
                )
            self._active_name = target.name
            self._persist_locked()
            return True, (
                "已切换到 %s：新查询的上传原件与暂存都写入该卷；%s 上已受理的任务"
                "继续执行，读写结束并清理暂存后该卷才显示可卸载。"
                % (target.label, current.label)
            )

    # -- status -------------------------------------------------------------
    def _leftover(self, volume: WorkVolume) -> tuple[list[str], int]:
        try:
            with os.scandir(volume.runs_dir) as iterator:
                names = [
                    entry.name
                    for entry in iterator
                    if entry.is_dir(follow_symlinks=False)
                ]
        except FileNotFoundError:
            return [], 0
        except OSError:
            return [], 0
        return names, dir_size(volume.runs_dir)

    def status(self) -> dict:
        with self._lock:
            volumes = []
            for volume in self.volumes:
                # Cheap re-check so a volume that disappeared shows up.
                probe = probe_volume(volume.root, write_check=False)
                self._available[volume.name] = probe
                bound = len(self._bound[volume.name])
                leftover_names, leftover_bytes = self._leftover(volume)
                if not probe.ok:
                    state = "unavailable"
                elif volume.name == self._active_name:
                    state = "active"
                elif bound:
                    # Even with no files visible, a bound run might still be
                    # reading or writing: the operator must wait.
                    state = "draining"
                elif leftover_names:
                    # Read/write is over but temp data was not cleaned up.
                    state = "residual"
                else:
                    state = "safe"
                volumes.append(
                    {
                        "name": volume.name,
                        "label": volume.label,
                        "root": volume.root,
                        "active": volume.name == self._active_name,
                        "available": probe.ok,
                        "reason": probe.reason,
                        "state": state,
                        "state_text": STATE_TEXT[state],
                        "bound": bound,
                        "leftover_dirs": len(leftover_names),
                        "leftover_bytes": leftover_bytes,
                        "leftover_human": human_bytes(leftover_bytes),
                        "leftover_names": leftover_names[:10],
                    }
                )
            return {
                "active": self._active_name,
                "volumes": volumes,
                "notice": self.notice,
            }
