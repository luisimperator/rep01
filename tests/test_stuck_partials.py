"""v8.5.3: kept partials must not freeze the pipeline.

HEAVY7 log, 2026-12-07: every download stalled for hours with
"insufficient free space: after=1.14 TB < min_free=1.2 TB". Partials kept by
pauses / night mode / fast-lane yields pile up in staging, and the budget
reserved each resumed job's FULL size, counting its partial twice.
"""
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import api as api_mod  # noqa: E402
from transcoder.config import Config  # noqa: E402
from transcoder.database import Database, JobState  # noqa: E402
from transcoder.dispatcher import DOWNLOAD_STATES, JobDispatcher  # noqa: E402

ROOT = "/HeavyDrops"
# Partials are created with truncate(): sparse on Linux, but Windows really
# allocates the bytes, and 100+ "GB" of them filled the CI machine's disk.
GB = 1024 ** 2 if sys.platform == "win32" else 1024 ** 3


def _cfg(tmp_path, **kw):
    return Config(dropbox_root=ROOT, min_size_gb=0.0,
                  local_staging_dir=str(tmp_path / "staging"),
                  database_path=str(tmp_path / "t.db"), **kw)


def _db(tmp_path):
    db = Database(tmp_path / "t.db")
    db.initialize()
    return db


def _partial(tmp_path, job_id, nbytes):
    d = tmp_path / "staging" / f"job_{job_id}"
    d.mkdir(parents=True, exist_ok=True)
    with open(d / "input.mp4.partial", "wb") as f:
        f.truncate(nbytes)              # sparse: size without the disk cost


class TestReserveOnlyWhatIsMissing:
    def test_resumed_job_reserves_remaining_bytes(self, tmp_path):
        from transcoder.workers import DownloadWorker

        cfg = _cfg(tmp_path)
        w = object.__new__(DownloadWorker)
        threading.Thread.__init__(w, name="downloader-0", daemon=True)
        w.config, w.db, w.claims = cfg, MagicMock(), None
        w.stop_event = threading.Event()
        w.dispatcher = MagicMock()
        w.dispatcher.is_download_paused.return_value = False
        w._abort_download = threading.Event()
        w._progress_marker = None
        w.disk_budget = MagicMock(enabled=True)
        w.disk_budget.wait_for_slot.return_value = False      # stop right there
        _partial(tmp_path, 7, 9 * GB)
        job = SimpleNamespace(id=7, dropbox_path=f"{ROOT}/A/cam.mp4", dropbox_rev="r1", kind="video",
                              dropbox_size=23 * GB)
        w.process_job(job)
        assert w.disk_budget.wait_for_slot.call_args[0][1] == 14 * GB

    def test_fresh_job_reserves_full_size(self, tmp_path):
        from transcoder.workers import DownloadWorker

        cfg = _cfg(tmp_path)
        w = object.__new__(DownloadWorker)
        threading.Thread.__init__(w, name="downloader-0", daemon=True)
        w.config, w.db, w.claims = cfg, MagicMock(), None
        w.stop_event = threading.Event()
        w.dispatcher = MagicMock()
        w.dispatcher.is_download_paused.return_value = False
        w._abort_download = threading.Event()
        w._progress_marker = None
        w.disk_budget = MagicMock(enabled=True)
        w.disk_budget.wait_for_slot.return_value = False
        job = SimpleNamespace(id=8, dropbox_path=f"{ROOT}/A/cam.mp4", dropbox_rev="r1", kind="video",
                              dropbox_size=23 * GB)
        w.process_job(job)
        assert w.disk_budget.wait_for_slot.call_args[0][1] == 23 * GB


class TestResumeFirst:
    def test_started_downloads_go_before_new_ones(self, tmp_path):
        cfg = _cfg(tmp_path)
        db = _db(tmp_path)
        d = JobDispatcher(cfg, db, threading.Event())
        # A big folder of fresh work, discovered first.
        fresh = [db.create_job(f"{ROOT}/Big/cam {i}.mp4", "r", 40 * GB, "o")
                 for i in range(30)]
        # Two older jobs elsewhere, each with a partial kept by a pause.
        far = db.create_job(f"{ROOT}/Old/a.mp4", "r", 40 * GB, "o")
        near = db.create_job(f"{ROOT}/Old/b.mp4", "r", 20 * GB, "o")
        _partial(tmp_path, far.id, 5 * GB)       # 35 GB to go
        _partial(tmp_path, near.id, 18 * GB)     # 2 GB to go
        d._refill(d.download_q, DOWNLOAD_STATES, prioritize_folder=True)
        first = [d.download_q.get_nowait().id for _ in range(3)]
        assert first[:2] == [near.id, far.id]
        assert first[2] in {j.id for j in fresh}

    def test_finished_or_failed_partials_are_ignored(self, tmp_path):
        cfg = _cfg(tmp_path)
        db = _db(tmp_path)
        d = JobDispatcher(cfg, db, threading.Event())
        done = db.create_job(f"{ROOT}/Old/a.mp4", "r", 40 * GB, "o",
                             state=JobState.DONE)
        _partial(tmp_path, done.id, 5 * GB)
        _partial(tmp_path, 99999, 5 * GB)        # no such job
        d._refill(d.download_q, DOWNLOAD_STATES, prioritize_folder=True)
        assert d.download_q.qsize() == 0


class TestStatsCache:
    def test_counted_once_per_ttl(self):
        a = MagicMock()
        a.db.get_stats.return_value = {"state_counts": {}}
        for _ in range(20):
            api_mod._cached_db_stats(a)
        assert a.db.get_stats.call_count == 1

    def test_stale_value_served_while_refreshing(self):
        a = MagicMock()
        a._totals_cache = {
            ("db_stats",): {"at": 0.0, "value": {"old": 1}, "refreshing": True},
        }
        assert api_mod._cached_db_stats(a) == {"old": 1}
        a.db.get_stats.assert_not_called()
