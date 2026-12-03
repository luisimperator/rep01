"""v8.5.1: the dashboard must answer fast even when Dropbox hangs or the log is huge.

Production symptom: the page sat on "connecting… / Fetching daemon status…"
forever. Two causes, both pinned here:
  1. /api/status (and /api/projection) called Dropbox users_get_space_usage
     inline whenever the 5-minute cache was stale, and failures weren't
     cached — with a flaky link every 3s poll hung for minutes and the
     browser's 6 connections per host filled up.
  2. /api/log read the whole, never-rotated transcoder.log on every poll.
"""
import logging
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import api as api_mod  # noqa: E402


class _HangingDropbox:
    def __init__(self, hang=5.0, fail=True):
        self.hang, self.fail, self.calls = hang, fail, 0

    def get_space_usage(self):
        self.calls += 1
        time.sleep(self.hang)
        if self.fail:
            raise OSError("SSL: UNEXPECTED_EOF_WHILE_READING")
        return {"used": 10, "allocated": 100, "team_used": None, "allocation_type": "team"}


def _api(dropbox, ttl=300.0):
    a = SimpleNamespace(
        config=SimpleNamespace(storage_target_tb=50.0),
        daemon=SimpleNamespace(dropbox=dropbox),
        _storage_cache=None, _storage_cache_at=0.0,
        _storage_cache_ttl_sec=ttl, _storage_cache_lock=threading.Lock(),
        _storage_refreshing=False,
    )
    return a


def _wait_refresh(a, timeout=5.0):
    end = time.time() + timeout
    while a._storage_refreshing and time.time() < end:
        time.sleep(0.01)


class TestStorageNeverBlocks:
    def test_status_returns_immediately_while_dropbox_hangs(self):
        dbx = _HangingDropbox(hang=3.0)
        a = _api(dbx)
        t = time.time()
        assert api_mod._dropbox_storage_snapshot(a) is None
        assert time.time() - t < 0.5

    def test_only_one_refresh_in_flight(self):
        dbx = _HangingDropbox(hang=0.5)
        a = _api(dbx)
        for _ in range(20):                       # 20 polls while the call hangs
            api_mod._dropbox_storage_snapshot(a)
        _wait_refresh(a)
        assert dbx.calls == 1

    def test_failure_is_cached_for_the_ttl(self):
        dbx = _HangingDropbox(hang=0.0)
        a = _api(dbx)
        api_mod._dropbox_storage_snapshot(a)
        _wait_refresh(a)
        for _ in range(10):
            api_mod._dropbox_storage_snapshot(a)
        _wait_refresh(a)
        assert dbx.calls == 1                     # no retry storm on a bad link

    def test_success_is_served_and_stale_value_kept_on_failure(self):
        dbx = _HangingDropbox(hang=0.0, fail=False)
        a = _api(dbx, ttl=0.0)
        api_mod._dropbox_storage_snapshot(a)
        _wait_refresh(a)
        snap = api_mod._dropbox_storage_snapshot(a)
        assert snap["used_bytes"] == 10 and snap["target_tb"] == 50.0
        _wait_refresh(a)
        dbx.fail = True                            # link breaks
        api_mod._dropbox_storage_snapshot(a)
        _wait_refresh(a)
        assert api_mod._dropbox_storage_snapshot(a)["used_bytes"] == 10


class TestLogTail:
    def _log(self, tmp_path, n_lines, pad=""):
        p = tmp_path / "transcoder.log"
        with open(p, "w", encoding="utf-8") as f:
            for i in range(n_lines):
                f.write(f"line {i} {pad}\n")
        return p

    def test_last_lines_of_a_big_file(self, tmp_path):
        p = self._log(tmp_path, 300_000, pad="x" * 100)     # ~32 MB
        lines = api_mod._tail_lines(p, 200)
        assert len(lines) == 200
        assert lines[0].startswith("line 299800 ")
        assert lines[-1].startswith("line 299999 ")

    def test_small_file_keeps_its_first_line(self, tmp_path):
        p = self._log(tmp_path, 5)
        assert api_mod._tail_lines(p, 200) == [f"line {i} " for i in range(5)]

    def test_reads_only_the_end(self, tmp_path, monkeypatch):
        p = self._log(tmp_path, 300_000, pad="x" * 100)
        read_sizes = []
        real_open = open

        class Spy:
            def __init__(self, f):
                self.f = f

            def __enter__(self):
                return self

            def __exit__(self, *a):
                self.f.close()

            def seek(self, *a):
                return self.f.seek(*a)

            def tell(self):
                return self.f.tell()

            def read(self, *a):
                data = self.f.read(*a)
                read_sizes.append(len(data))
                return data

        monkeypatch.setattr(api_mod, "open", lambda *a, **k: Spy(real_open(*a, **k)),
                            raising=False)
        api_mod._tail_lines(p, 200)
        assert sum(read_sizes) <= 256 * 1024

    def test_endpoint_payload(self, tmp_path):
        self._log(tmp_path, 1000)
        a = SimpleNamespace(config=SimpleNamespace(log_dir=str(tmp_path)))
        out = api_mod._log_payload(a, {"lines": ["50"]})
        assert out["ok"] and out["count"] == 50 and out["lines"][-1] == "line 999 "


class TestLogRotation:
    def test_daemon_log_rotates(self, tmp_path):
        from logging.handlers import RotatingFileHandler

        from transcoder import main as m

        root = logging.getLogger()
        before = list(root.handlers)
        try:
            for h in before:
                root.removeHandler(h)
            m.setup_logging(False, tmp_path / "transcoder.log")
            fh = [h for h in root.handlers if isinstance(h, RotatingFileHandler)]
            assert len(fh) == 1
            assert fh[0].maxBytes == m.LOG_MAX_BYTES > 0
            assert fh[0].backupCount == m.LOG_BACKUP_COUNT > 0
        finally:
            for h in list(root.handlers):
                root.removeHandler(h)
                h.close()
            for h in before:
                root.addHandler(h)
