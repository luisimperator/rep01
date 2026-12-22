"""Whole-tree listings: fewer of them, and not all kept in memory (v8.6.0)."""
import sys
import time
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import reorganize  # noqa: E402
from transcoder.cold_sweep import _collect  # noqa: E402
from transcoder.config import Config  # noqa: E402
from transcoder.database import Database  # noqa: E402
from transcoder.dropbox_client import DropboxFileInfo  # noqa: E402
from transcoder.main import Daemon  # noqa: E402


def _e(path, when=datetime(2026, 1, 1)):
    return DropboxFileInfo(path=path, name=path.rsplit("/", 1)[1], size=1, rev="r",
                           server_modified=when)


def _daemon(tmp_path, cold_last=None, hours=24.0):
    d = object.__new__(Daemon)
    d.config = SimpleNamespace(cleanup_dot_underscore_min_interval_hours=hours)
    d.db = Database(tmp_path / "t.db")
    d.db.initialize()
    d.cold_sweep = None if cold_last is None else SimpleNamespace(
        status=lambda: {"last": cold_last})
    return d


class TestSweepInterval:
    def test_due_once_then_not_for_a_day(self, tmp_path):
        d = _daemon(tmp_path)
        assert d._dot_underscore_sweep_due()
        d.db.set_setting(d._DOTU_LAST_SETTING, str(time.time() - 23 * 3600))
        assert not d._dot_underscore_sweep_due()
        d.db.set_setting(d._DOTU_LAST_SETTING, str(time.time() - 25 * 3600))
        assert d._dot_underscore_sweep_due()

    def test_nightly_cold_sweep_counts_only_when_it_finished(self, tmp_path):
        at = time.time() - 3600
        assert not _daemon(tmp_path, {"status": "done", "finished_at": at})._dot_underscore_sweep_due()
        assert _daemon(tmp_path, {"status": "aborted", "finished_at": at})._dot_underscore_sweep_due()

    def test_zero_means_no_limit(self, tmp_path):
        d = _daemon(tmp_path, {"status": "done", "finished_at": time.time()}, hours=0)
        assert d._dot_underscore_sweep_due()


class TestCollect:
    def test_keeps_what_the_passes_need(self):
        cfg = Config(dropbox_token="x")
        n, keep, roots = _collect(iter([
            _e("/P/A/cam.mp4"), _e("/P/A/h265/cam.mp4"), _e("/P/A/a.wav"),
            _e("/P/A/._cam.mp4"), _e("/P/A/x.jpg"), _e("/P/A/edit.prproj"),
            _e("/P/A/Proxies/p1.mov"), _e("/P/A/Proxies/p2.mov", datetime(2026, 5, 1)),
        ]), cfg)
        assert n == 8
        assert [e.path for e in keep] == [
            "/P/A/cam.mp4", "/P/A/h265/cam.mp4", "/P/A/a.wav", "/P/A/._cam.mp4"]
        (root, (_kind, newest)), = roots.items()
        assert root == "/P/A/Proxies" and newest == datetime(2026, 5, 1)

    def test_dot_underscore_sweep_never_holds_the_tree(self, monkeypatch):
        got = {}
        monkeypatch.setattr(
            reorganize, "sweep_dot_underscore_in_entries",
            lambda dbx, entries, *a, **k: got.setdefault("n", len(entries)) and {} or {})
        dbx = MagicMock()
        dbx.list_folder.return_value = iter(
            [_e(f"/P/f{i}.mp4") for i in range(500)] + [_e("/P/._a")])
        reorganize.sweep_dot_underscore_under_root(dbx, "/P", 1, ["P"])
        assert got["n"] == 1
