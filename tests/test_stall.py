"""Downloads refused for days must be loud, and must not hold the fast lane."""
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import api as api_mod  # noqa: E402
from transcoder import reorganize  # noqa: E402
from transcoder.config import Config  # noqa: E402
from transcoder.database import Database, JobState  # noqa: E402
from transcoder.disk_budget import DiskBudget  # noqa: E402
from transcoder.dispatcher import JobDispatcher  # noqa: E402
from transcoder.progress import ActivityRegistry  # noqa: E402
from transcoder.self_health import SelfHealthAgent  # noqa: E402
from transcoder.stall import Stall, StallMonitor  # noqa: E402
from transcoder.workers import DownloadWorker  # noqa: E402

GB = 10 ** 9
ROOT = "/HeavyDrops"


@pytest.fixture
def rig(tmp_path, monkeypatch):
    """HEAVY7 on 2026-12-21: 1210 GB free, 1200 GB reserve, work queued."""
    cfg = Config(
        dropbox_token="x", dropbox_root=ROOT, local_staging_dir=tmp_path / "s",
        log_dir=tmp_path / "l", database_path=tmp_path / "t.db",
        disk_budget={"enabled": True, "min_free_bytes": 1200 * GB,
                     "max_staging_bytes": 2000 * GB, "poll_interval_sec": 1},
    )
    db = Database(cfg.database_path)
    db.initialize()
    stop = threading.Event()
    monkeypatch.setattr(reorganize, "KEPT_ORIGINALS", [])
    budget = DiskBudget(cfg.local_staging_dir, db, cfg.disk_budget.max_staging_bytes,
                        cfg.disk_budget.min_free_bytes, 1, True)
    free = {"bytes": 1210 * GB}
    monkeypatch.setattr(budget, "_free_on_staging", lambda: free["bytes"])
    disp = JobDispatcher(cfg, db, stop)
    reg = ActivityRegistry()
    r = SimpleNamespace(cfg=cfg, db=db, stop=stop, budget=budget, free=free, disp=disp,
                        reg=reg, mon=StallMonitor(cfg, db, disp, budget, reg))
    yield r
    stop.set()


def _until(cond, sec=6.0):
    end = time.monotonic() + sec
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.02)
    return False


def _downloader(rig, i=0, on_download=None):
    w = DownloadWorker(i, rig.cfg, rig.db, MagicMock(), MagicMock(), rig.stop,
                       rig.disp, disk_budget=rig.budget)
    w._download_job = on_download or (lambda job: None)
    return w


def _age(rig, barred_h=0.0, idle_h=0.0):
    now = time.time()
    if rig.budget._barred_since:
        rig.budget._barred_since = now - barred_h * 3600
    rig.reg.last_progress_at = rig.mon._not_before = now - idle_h * 3600


class TestBarredWorker:
    def test_pause_frees_the_slot(self, rig):
        job = rig.db.create_job(f"{ROOT}/A/a.mp4", "r", 50 * GB, "o")
        t = threading.Thread(target=_downloader(rig).process_job, args=(job,), daemon=True)
        t.start()
        assert _until(lambda: rig.budget.barred())
        rig.disp.pause()
        t.join(5)
        assert not t.is_alive() and rig.budget.barred() is None
        assert rig.db.get_job(job.id).state == JobState.NEW
        assert rig.db.get_job(job.id).retry_count == 0

    def test_fast_lane_runs_while_the_backlog_is_barred(self, rig):
        """Real workers and dispatcher; the disk never has room for backlog."""
        done = []
        n = rig.cfg.concurrency.download_workers
        for i in range(n + 3):
            rig.db.create_job(f"{ROOT}/Old/{i}.mp4", "r", 50 * GB, "o")

        def finish(job):
            done.append(job.dropbox_path)
            rig.db.update_job_state(job.id, JobState.DOWNLOADED)

        workers = [_downloader(rig, i, finish) for i in range(n)]
        rig.disp.poll_interval = 0.05
        rig.disp.start()
        for w in workers:
            w.start()
        assert _until(lambda: (rig.budget.barred() or {}).get("jobs") == n)
        rig.db.create_job(f"{ROOT}/Podfactory/ep/iso.mp4", "r", 50 * GB, "o")
        assert _until(lambda: done), "episode still stuck behind the backlog"
        assert done == [f"{ROOT}/Podfactory/ep/iso.mp4"]

    def test_fast_lane_floor_is_half_not_zero(self, rig):
        assert not rig.budget.can_admit(50 * GB)[0]
        assert rig.budget.can_admit(50 * GB, 0.5)[0]
        rig.free["bytes"] = 640 * GB
        assert not rig.budget.can_admit(50 * GB, 0.5)[0]

    def test_a_finished_partial_is_never_refused(self, rig):
        rig.free["bytes"] = 1 * GB
        assert rig.budget.can_admit(0) == (True, None)

    def test_fast_lane_grant_does_not_reset_the_backlog_clock(self, rig):
        rig.budget._note_denied(1, 50 * GB, 1200 * GB, "insufficient free space")
        rig.budget._barred_since = 123.0
        assert rig.budget.wait_for_slot(2, 5 * GB, rig.stop, min_free_scale=0.5)
        assert rig.budget.barred()["since"] == 123.0
        rig.free["bytes"] = 3000 * GB
        assert rig.budget.wait_for_slot(3, 5 * GB, rig.stop)
        assert rig.budget.barred() is None


class TestMonitor:
    def _bar(self, rig):
        rig.budget._note_denied(1, 50 * GB, 1200 * GB, "insufficient free space: x")

    def test_disk_reason_with_the_numbers(self, rig):
        self._bar(rig)
        _age(rig, barred_h=5, idle_h=5)
        s = rig.mon.check()
        assert s.kind == "disk"
        assert "5 hours" in s.detail and "1,210 GB free" in s.detail
        assert "keep 1,200 GB free" in s.detail and "Free up 40 GB" in s.detail

    def test_brief_wait_or_busy_pipeline_is_normal(self, rig):
        self._bar(rig)
        _age(rig, barred_h=0.1, idle_h=0.1)
        assert rig.mon.check() is None
        _age(rig, barred_h=3, idle_h=0)          # an encode is running
        assert rig.mon.check() is None
        _age(rig, barred_h=7, idle_h=0)          # but not for ever
        assert rig.mon.check().kind == "disk"

    def test_paused_is_not_stuck_and_resume_starts_fresh(self, rig):
        rig.db.create_job(f"{ROOT}/A/a.mp4", "r", GB, "o")
        _age(rig, idle_h=30)
        rig.disp.pause()
        assert rig.mon.check() is None
        rig.disp.resume()
        assert rig.mon.check() is None

    def test_idle_only_when_there_is_work(self, rig):
        _age(rig, idle_h=30)
        assert rig.mon.check() is None
        rig.db.create_job("/OldRoot/a.mp4", "r", GB, "o")     # another watch folder
        assert rig.mon.check() is None
        rig.db.create_job(f"{ROOT}/A/a.mp4", "r", GB, "o")
        assert rig.mon.check().kind == "idle"

    def test_progress_moves_the_clock_but_repeats_do_not(self, rig):
        rig.reg.begin("w", "download", 1, "/a", bytes_total=10)
        rig.reg.last_progress_at = 0
        rig.reg.update("w", bytes_done=0)
        assert rig.reg.last_progress_at == 0
        rig.reg.update("w", bytes_done=5)
        assert rig.reg.last_progress_at > 0


class TestAlarm:
    def _agent(self, rig, stall):
        rep = MagicMock(enabled=True)
        mon = SimpleNamespace(check=lambda: stall["now"])
        dbx = MagicMock()
        dbx.check_connection.return_value = True
        return SelfHealthAgent(rig.cfg, rig.db, rig.disp, dbx, rep, rig.stop,
                               stall_monitor=mon), rep

    def _stall(self, detail="5 hours"):
        return Stall("disk", 0.0, "Downloads stopped: not enough free disk", detail)

    def test_reported_once_with_a_stable_title(self, rig):
        stall = {"now": self._stall("5 hours")}
        agent, rep = self._agent(rig, stall)
        agent._stall_tick()
        stall["now"] = self._stall("6 hours")
        agent._stall_tick()
        agent.run_once()
        assert rep.report.call_count == 1
        kw = rep.report.call_args.kwargs
        assert kw["summary"] == "progress: Downloads stopped: not enough free disk"
        assert "5 hours" in kw["log_tail"]

    def test_summary_is_not_ok_during_a_stall(self, rig):
        agent, _ = self._agent(rig, {"now": self._stall()})
        s = agent.run_once()
        assert s["headline"].startswith("FAILURES") and s["escalations"] == 1

    def test_healthy_run_posts_nothing(self, rig):
        agent, rep = self._agent(rig, {"now": None})
        assert agent.run_once()["headline"].startswith("OK")
        rep.report.assert_not_called()

    def test_loop_ticks_between_full_checks(self, rig, monkeypatch):
        agent, rep = self._agent(rig, {"now": self._stall()})
        agent.STALL_TICK_SEC = 0.05
        threading.Timer(1.2, rig.stop.set).start()
        assert agent._sleep(30) is True
        assert rep.report.call_count == 1


class TestDashboard:
    def _api(self, rig, stall):
        return SimpleNamespace(
            config=rig.cfg, db=rig.db, dispatcher=rig.disp,
            started_at_epoch=time.time() - 9999,
            daemon=SimpleNamespace(last_scan_error=None, stall_monitor=SimpleNamespace(
                check=lambda: stall)))

    def test_card_is_red_with_the_reason(self, rig):
        s = Stall("disk", 0.0, "Downloads stopped: not enough free disk", "why")
        p = api_mod._lighthouse_payload(self._api(rig, s))
        assert (p["status"], p["headline"], p["detail"]) == ("red", s.headline, "why")

    def test_no_stall_no_red(self, rig):
        assert api_mod._lighthouse_payload(self._api(rig, None))["status"] == "green"

    def test_ten_polls_count_the_jobs_table_once(self, rig):
        a = self._api(rig, None)
        calls = []
        for name in ("get_savings_stats", "get_earliest_done_at",
                     "get_savings_stats_buckets", "get_folder_census_totals"):
            real = getattr(rig.db, name)
            setattr(rig.db, name, lambda *x, _r=real, _n=name, **k: calls.append(_n) or _r(*x, **k))
        a._storage_cache = None
        for _ in range(10):
            api_mod._lighthouse_payload(a)
            api_mod._stats_payload(a)
        first = len(calls)
        assert first == 4 + 3      # one round of each payload's queries
