"""Tests for the downloads-only pause (v8.7.0).

Dropbox downloads stop so the link is free for the editors, while encoding,
WAV→MP3 and uploads carry on with what is already in staging. The full pause
is another switch and keeps working as before.

Pinned contract:
  1. While only downloads are paused, transcode/audio/upload queues refill and
     download_q doesn't, fast lane and resumable partials included.
  2. No download starts: jobs already queued go back untouched. One in flight
     stops within seconds, keeps its partial, goes back to NEW, releases its
     disk reservation and counts no retry.
  3. A timed pause ends by itself. Calling it again SETS the time left.
  4. Neither pause sets, clears or extends the other; night mode only handles
     the full one.
  5. It is never reported as a stuck pipeline, but an encode that really
     stopped still is.
"""
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import api as api_mod  # noqa: E402
from transcoder import workers as workers_mod  # noqa: E402
from transcoder.api import ApiServer  # noqa: E402
from transcoder.availability import AvailabilityWorker  # noqa: E402
from transcoder.config import Config  # noqa: E402
from transcoder.database import Database, JobState  # noqa: E402
from transcoder.disk_budget import DiskBudget  # noqa: E402
from transcoder.dispatcher import JobDispatcher  # noqa: E402
from transcoder.dropbox_client import DropboxClient  # noqa: E402
from transcoder.progress import ActivityRegistry  # noqa: E402
from transcoder.self_health import SelfHealthAgent  # noqa: E402
from transcoder.stall import StallMonitor  # noqa: E402
from transcoder.telemetry import StatusPublisher  # noqa: E402
from transcoder.watchdog import Watchdog  # noqa: E402
from transcoder.workers import DownloadPaused, DownloadWorker  # noqa: E402

ROOT = "/HeavyDrops"
POD = f"{ROOT}/Podfactory3/ep/video/Video ISO Files"
H = 3600


@pytest.fixture
def rig(tmp_path):
    cfg = Config(
        dropbox_token="x", dropbox_root=ROOT, min_size_gb=0.0,
        local_staging_dir=tmp_path / "staging", log_dir=tmp_path / "log",
        database_path=tmp_path / "t.db", dispatcher={"poll_interval_sec": 0.5},
        disk_budget={"enabled": True, "min_free_bytes": 1 << 30},
    )
    cfg.local_staging_dir.mkdir()
    cfg.log_dir.mkdir()
    db = Database(cfg.database_path)
    db.initialize()
    stop = threading.Event()
    disp = JobDispatcher(cfg, db, stop)
    disp.poll_interval = 0.05
    budget = DiskBudget(cfg.local_staging_dir, db, 1 << 50, 1 << 30, 1, True)
    r = SimpleNamespace(cfg=cfg, db=db, stop=stop, disp=disp, budget=budget, tmp=tmp_path)
    yield r
    stop.set()


def _until(cond, sec=5.0):
    end = time.monotonic() + sec
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


def _job(rig, path, state=JobState.NEW, size=100, **kw):
    j = rig.db.create_job(path, "r1", size, path.replace("/video/", "/h265/"), **kw)
    if state != JobState.NEW:
        rig.db.update_job_state(j.id, state)
    return j.id


def _worker(rig, dropbox=None, i=0):
    dbx = dropbox or MagicMock()
    return DownloadWorker(i, rig.cfg, rig.db, dbx, MagicMock(), rig.stop, rig.disp,
                          disk_budget=rig.budget)


def _left(d):
    return d.download_pause_remaining_sec()


# ----------------------------------------------------------------- the switch


class TestTimer:
    def test_timed_pause_reports_remaining_since_and_by(self, rig):
        d = rig.disp
        d.pause_downloads(3 * H, by="curl/8 (127.0.0.1)")
        assert d.is_download_paused()
        assert 3 * H - 5 < _left(d) <= 3 * H
        assert abs(d.download_paused_since - time.time()) < 5
        assert d.download_paused_by == "curl/8 (127.0.0.1)"

    def test_second_call_sets_the_time_instead_of_adding(self, rig):
        d = rig.disp
        d.pause_downloads(3 * H)
        since = d.download_paused_since
        d.pause_downloads(3 * H)
        assert 3 * H - 5 < _left(d) <= 3 * H
        d.pause_downloads(1 * H)                       # shorter is fine too
        assert 1 * H - 5 < _left(d) <= 1 * H
        assert d.download_paused_since == since        # still the same pause

    def test_manual_pause_never_ends_by_itself(self, rig):
        d = rig.disp
        d.pause_downloads(3 * H)
        d.pause_downloads()
        assert d.is_download_paused() and _left(d) is None
        d._expire_download_pause()
        assert d.is_download_paused()

    def test_expires_only_after_the_deadline(self, rig):
        d = rig.disp
        d.pause_downloads(H)
        d._expire_download_pause()
        assert d.is_download_paused()
        d._download_pause_until = time.monotonic() - 1
        d._expire_download_pause()
        assert not d.is_download_paused()
        assert (_left(d), d.download_paused_since, d.download_paused_by) == (None, None, "")

    def test_run_loop_ends_it_and_downloads_start_again(self, rig):
        jid = _job(rig, f"{ROOT}/A/a.mp4")
        rig.disp.pause_downloads(0.4)
        rig.disp.start()
        time.sleep(0.2)
        assert rig.disp.download_q.qsize() == 0
        assert _until(lambda: rig.disp.download_q.qsize() == 1)
        assert not rig.disp.is_download_paused()
        assert rig.disp.download_q.get_nowait().id == jid

    def test_ends_even_during_a_full_pause(self, rig):
        rig.disp.pause()
        rig.disp.pause_downloads(0.1)
        rig.disp.start()
        assert _until(lambda: not rig.disp.is_download_paused())
        assert rig.disp.is_paused()

    def test_resume_starts_fresh(self, rig):
        d = rig.disp
        d.pause_downloads(3 * H)
        d.resume_downloads()
        assert not d.is_download_paused() and _left(d) is None


class TestTwoIndependentPauses:
    def test_full_pause_and_resume_leave_the_download_pause(self, rig):
        d = rig.disp
        d.pause_downloads(3 * H, by="me")
        d.pause(1 * H)
        d.pause(1 * H)
        assert 2 * H - 5 < d.pause_remaining_sec() <= 2 * H      # still stacks
        assert 3 * H - 5 < _left(d) <= 3 * H                     # untouched
        d.resume()
        assert not d.is_paused()
        assert d.is_download_paused() and d.download_paused_by == "me"

    def test_download_pause_and_resume_leave_the_full_pause(self, rig):
        d = rig.disp
        d.pause(5 * H, by="me")
        d.pause_downloads(1 * H)
        d.resume_downloads()
        assert d.is_paused() and d.paused_by == "me"
        assert 5 * H - 5 < d.pause_remaining_sec() <= 5 * H

    def test_full_pause_expiring_leaves_the_download_pause(self, rig):
        d = rig.disp
        d.pause(H)
        d.pause_downloads()
        d._pause_until = time.monotonic() - 1
        d._expire_timed_pause()
        assert not d.is_paused() and d.is_download_paused()

    def test_download_pause_is_not_a_pause_for_everyone_else(self, rig):
        rig.disp.pause_downloads()
        assert not rig.disp.is_paused() and rig.disp.pause_remaining_sec() is None

    def test_night_mode_neither_clears_nor_overrides_it(self, rig):
        """A whole night cycle: yield to the user, then work again."""
        rig.cfg.availability.enabled = True
        rig.cfg.availability.check_interval_sec = 5
        answers = iter([(False, "user active"), (True, "night")])
        w = AvailabilityWorker(rig.cfg, rig.disp, rig.stop, lambda: 0)
        seen = []

        def should_work(*_a):
            seen.append((rig.disp.is_paused(), rig.disp.is_download_paused()))
            return next(answers)

        w.gate = SimpleNamespace(should_work=should_work)
        ticks = iter([False, True])
        w.stop_event = SimpleNamespace(is_set=lambda: False, wait=lambda _s: next(ticks))
        rig.disp.pause_downloads(3 * H, by="me")
        w.run()
        assert seen == [(False, True), (True, True)]
        assert not rig.disp.is_paused()
        assert rig.disp.is_download_paused() and rig.disp.download_paused_by == "me"
        assert 3 * H - 5 < _left(rig.disp) <= 3 * H


# ----------------------------------------------------------------- the queues


def _fill(rig):
    """One job per stage, plus every way a download can enter its queue."""
    ids = SimpleNamespace(
        backlog=_job(rig, f"{ROOT}/A/a.mp4"),
        fast=_job(rig, f"{POD}/cam1.mp4"),
        partial=_job(rig, f"{ROOT}/B/b.mp4"),
        whole=_job(rig, f"{ROOT}/C/c.mp4"),
        video=_job(rig, f"{ROOT}/D/d.mp4", JobState.DOWNLOADED),
        audio=_job(rig, f"{ROOT}/E/e.wav", JobState.DOWNLOADED, kind="audio"),
        upload=_job(rig, f"{ROOT}/F/f.mp4", JobState.UPLOADING),
    )
    for jid, name, size in ((ids.partial, "input.mp4.partial", 60),
                            (ids.whole, "input.mp4", 100)):
        d = rig.cfg.local_staging_dir / f"job_{jid}"
        d.mkdir()
        (d / name).write_bytes(b"x" * size)
    return ids


def _ids(q):
    return {j.id for j in q.queue}


class TestDispatcherQueues:
    def test_only_the_download_queue_stops(self, rig):
        ids = _fill(rig)
        rig.disp.pause_downloads()
        rig.disp.start()
        # A file already whole on disk needs no download: it is still adopted.
        assert _until(lambda: _ids(rig.disp.transcode_q) == {ids.video, ids.whole})
        assert _until(lambda: _ids(rig.disp.audio_transcode_q) == {ids.audio})
        assert _until(lambda: _ids(rig.disp.upload_q) == {ids.upload})
        time.sleep(0.3)
        assert rig.disp.download_q.qsize() == 0        # fast lane and partial too

        rig.disp.resume_downloads()
        assert _until(lambda: _ids(rig.disp.download_q) == {ids.backlog, ids.fast, ids.partial})

    def test_full_pause_still_stops_every_queue(self, rig):
        _fill(rig)
        rig.disp.pause()
        rig.disp.start()
        time.sleep(0.4)
        d = rig.disp
        assert [q.qsize() for q in (d.download_q, d.transcode_q, d.audio_transcode_q,
                                    d.upload_q)] == [0, 0, 0, 0]


# ----------------------------------------------------------------- the worker


class TestQueuedJobsDoNotStart:
    def test_backlog_and_fast_lane_go_back_untouched(self, rig):
        """Both were in download_q before the pause. Real threads."""
        ids = [_job(rig, f"{ROOT}/A/{i}.mp4") for i in range(3)] + [_job(rig, f"{POD}/cam1.mp4")]
        ids.append(_job(rig, f"{POD}/keyed.mov"))
        rig.disp._refill(rig.disp.download_q, {JobState.NEW}, prioritize_folder=True)
        assert rig.disp.download_q.qsize() == 5
        rig.disp.pause_downloads()
        dbx = MagicMock()
        workers = [_worker(rig, dbx, i) for i in range(2)]
        for w in workers:
            w.start()
        rig.disp.start()
        assert _until(lambda: rig.disp.download_q.qsize() == 0 and not rig.disp._active_set)
        time.sleep(0.2)
        assert dbx.method_calls == []                  # not one call to Dropbox
        for i in ids:
            j = rig.db.get_job(i)
            assert (j.state, j.retry_count, j.error_message) == (JobState.NEW, 0, None)
        assert rig.db.total_reserved_bytes() == 0

    def test_waiting_for_disk_gives_up_the_slot(self, rig, monkeypatch):
        jid = _job(rig, f"{ROOT}/A/a.mp4")
        monkeypatch.setattr(rig.budget, "_free_on_staging", lambda: 0)
        t = threading.Thread(target=_worker(rig).process_job, args=(rig.db.get_job(jid),),
                             daemon=True)
        t.start()
        assert _until(lambda: rig.budget.barred())
        rig.disp.pause_downloads()
        t.join(4)
        assert not t.is_alive() and rig.budget.barred() is None
        assert rig.db.get_job(jid).state == JobState.NEW


class _Cdn:
    """requests.get over an in-memory file, slow enough to be interrupted."""

    def __init__(self, data, delay=0.02, chunk=1000):
        self.data, self.delay, self.chunk, self.ranges = data, delay, chunk, []

    def get(self, url, headers=None, stream=True, timeout=None):
        a, b = headers["Range"].split("=")[1].split("-")
        self.ranges.append(int(a))
        body = self.data[int(a):int(b) + 1]

        def chunks(chunk_size=None):
            for i in range(0, len(body), self.chunk):
                time.sleep(self.delay)
                yield body[i:i + self.chunk]

        return SimpleNamespace(status_code=206, iter_content=chunks, close=lambda: None,
                               headers={}, raise_for_status=lambda: None)


def _client(data, monkeypatch, cdn):
    """The real DropboxClient download code over a fake SDK and CDN."""
    import requests

    from transcoder import dropbox_client as dc

    class Meta(SimpleNamespace):
        pass

    c = object.__new__(DropboxClient)
    c.max_retries, c.retry_delay, c.rate_limiter = 1, 0.0, None
    meta = Meta(name="a.mp4", path_display=f"{ROOT}/A/a.mp4", path_lower="", rev="r1",
                size=len(data), content_hash=None, server_modified=datetime(2026, 1, 1),
                client_modified=datetime(2026, 1, 1))
    c._dbx = SimpleNamespace(
        files_get_metadata=lambda p: meta,
        files_get_temporary_link=lambda p: SimpleNamespace(link="https://cdn/x"))
    monkeypatch.setattr(dc, "FileMetadata", Meta)
    monkeypatch.setattr(requests, "get", cdn.get)
    return c


class TestInFlight:
    DATA = bytes(range(256)) * 400                     # 102 400 bytes

    @pytest.mark.parametrize("path", [f"{ROOT}/A/a.mp4", f"{POD}/a.mp4"])
    def test_stops_keeps_the_partial_and_resumes_from_it(self, rig, monkeypatch, path):
        cdn = _Cdn(self.DATA)
        jid = _job(rig, path, size=len(self.DATA))
        w = _worker(rig, _client(self.DATA, monkeypatch, cdn))
        w.scanner.verify_job_rev.return_value = True
        partial = rig.cfg.local_staging_dir / f"job_{jid}" / "input.mp4.partial"
        t = threading.Thread(target=w.process_job, args=(rig.db.get_job(jid),), daemon=True)
        t.start()
        assert _until(lambda: partial.exists() and partial.stat().st_size > 5000)
        assert rig.db.total_reserved_bytes() == len(self.DATA)

        started = time.monotonic()
        rig.disp.pause_downloads(3 * H)
        t.join(5)
        assert not t.is_alive() and time.monotonic() - started < 3
        j = rig.db.get_job(jid)
        assert (j.state, j.retry_count, j.error_message) == (JobState.NEW, 0, None)
        assert rig.db.total_reserved_bytes() == 0
        kept = partial.stat().st_size
        assert 5000 < kept < len(self.DATA)

        rig.disp.resume_downloads()
        cdn.delay = 0
        w.process_job(rig.db.get_job(jid))
        assert cdn.ranges == [0, kept]                 # only what was missing
        assert rig.db.get_job(jid).state == JobState.DOWNLOADED
        assert (partial.parent / "input.mp4").read_bytes() == self.DATA

    def test_partial_is_first_in_line_after_the_pause(self, rig):
        for i in range(40):
            _job(rig, f"{ROOT}/Big/{i}.mp4")
        jid = _job(rig, f"{ROOT}/Z/z.mp4")
        d = rig.cfg.local_staging_dir / f"job_{jid}"
        d.mkdir()
        (d / "input.mp4.partial").write_bytes(b"x" * 60)
        rig.disp._refill(rig.disp.download_q, {JobState.NEW}, prioritize_folder=True)
        assert rig.disp.download_q.get_nowait().id == jid


class TestEveryCheckpoint:
    """Each place where DownloadWorker looks at the pause reacts to either."""

    PAUSES = pytest.mark.parametrize("pause", ["pause", "pause_downloads"])

    @PAUSES
    def test_slot_interrupt(self, rig, pause):
        getattr(rig.disp, pause)()
        with pytest.raises(DownloadPaused):
            _worker(rig)._make_slot_interrupt(priority=True)()

    @PAUSES
    def test_progress_callback(self, rig, pause):
        jid = _job(rig, f"{ROOT}/A/a.mp4")
        cb = _worker(rig)._make_progress_callback(rig.db.get_job(jid))
        cb(1, 100)
        getattr(rig.disp, pause)()
        with pytest.raises(DownloadPaused):
            cb(2, 100)

    @PAUSES
    def test_hash_check_keeps_the_file(self, rig, pause, tmp_path):
        jid = _job(rig, f"{ROOT}/A/a.mp4")
        dbx = MagicMock()
        dbx.get_metadata.return_value = SimpleNamespace(rev="r1", content_hash="0" * 64)
        dbx.compute_content_hash.side_effect = object.__new__(DropboxClient).compute_content_hash
        f = tmp_path / "input.mp4.partial"
        f.write_bytes(b"x" * 100)
        getattr(rig.disp, pause)()
        with pytest.raises(DownloadPaused):
            _worker(rig, dbx)._verify_download(rig.db.get_job(jid), f)
        assert f.exists()

    @PAUSES
    def test_backlog_held_for_the_fast_lane(self, rig, pause, monkeypatch):
        """Paused while already sitting in the priority throttle loop."""
        jid = _job(rig, f"{ROOT}/A/a.mp4")
        cb = _worker(rig)._make_progress_callback(rig.db.get_job(jid))
        monkeypatch.setattr(rig.disp, "should_throttle_for_priority", lambda n: True)
        monkeypatch.setattr(workers_mod.time, "sleep", lambda s: getattr(rig.disp, pause)())
        with pytest.raises(DownloadPaused):
            cb(1, 100)

    def test_convoy_wait_reacts_to_the_download_pause(self, rig, monkeypatch):
        """That loop could hold a paused download for convoy_keepalive_sec."""
        jid = _job(rig, f"{ROOT}/A/a.mp4")
        cb = _worker(rig)._make_progress_callback(rig.db.get_job(jid))
        monkeypatch.setattr(rig.disp, "should_throttle_download", lambda n: True)
        naps = []
        monkeypatch.setattr(workers_mod.time, "sleep",
                            lambda s: (naps.append(s), rig.disp.pause_downloads()))
        with pytest.raises(DownloadPaused):
            cb(1, 100)
        assert len(naps) == 1

    def test_the_other_workers_never_look_at_it(self):
        src = Path(workers_mod.__file__).read_text(encoding="utf-8")
        after = src[src.index("class TranscodeWorker("):]
        assert "is_download_paused" not in after and "_on_hold" not in after
        assert after.count("self.dispatcher.is_paused()") == 2


def test_encoding_runs_while_downloads_are_paused(rig, monkeypatch):
    """The real ffmpeg loop: the full pause kills it, this one doesn't."""
    from transcoder.workers import TranscodePaused, TranscodeWorker

    jid = _job(rig, f"{ROOT}/A/a.mp4")
    w = TranscodeWorker(0, rig.cfg, rig.db, rig.stop, rig.disp)
    cmd = SimpleNamespace(args=[sys.executable, "-c", "print('frame'); import time; time.sleep(0.3)"],
                          expected_duration_sec=1.0)
    rig.disp.pause_downloads()
    assert w._run_ffmpeg(cmd, rig.db.get_job(jid)) is True
    rig.disp.pause()
    with pytest.raises(TranscodePaused):
        w._run_ffmpeg(cmd, rig.db.get_job(jid))


# ----------------------------------------------------------------- not a stall


class TestNeverReportedAsStuck:
    @pytest.fixture
    def mon(self, rig):
        reg = ActivityRegistry()
        m = StallMonitor(rig.cfg, rig.db, rig.disp, rig.budget, reg)

        def age(hours):
            reg.last_progress_at = m._not_before = time.time() - hours * H

        m.age = age
        return m

    def test_files_waiting_for_download_are_not_a_stall(self, rig, mon):
        _job(rig, f"{ROOT}/A/a.mp4")
        mon.age(30)
        assert mon.check().kind == "idle"              # without the pause it is
        rig.disp.pause_downloads()
        mon.age(30)
        assert mon.check() is None

    def test_no_false_alarm_the_moment_downloads_resume(self, rig, mon):
        _job(rig, f"{ROOT}/A/a.mp4")
        rig.disp.pause_downloads()
        mon.age(30)
        mon.check()
        rig.disp.resume_downloads()
        assert mon.check() is None

    @pytest.mark.parametrize("state", [JobState.DOWNLOADED, JobState.UPLOADING])
    def test_an_encode_or_upload_that_stopped_still_is(self, rig, mon, state):
        _job(rig, f"{ROOT}/A/a.mp4", state)
        rig.disp.pause_downloads()
        mon.age(30)
        assert mon.check().kind == "idle"

    def test_disk_refusals_from_before_the_pause_are_not_reported(self, rig, mon):
        rig.budget._note_denied(1, 10, 10, "insufficient free space")
        rig.budget._barred_since = time.time() - 30 * H
        assert mon.check().kind == "disk"
        rig.disp.pause_downloads()
        assert mon.check() is None

    def test_self_health_is_ok(self, rig, mon):
        _job(rig, f"{ROOT}/A/a.mp4")
        rig.disp.pause_downloads()
        mon.age(30)
        rep = MagicMock(enabled=True)
        dbx = MagicMock()
        dbx.check_connection.return_value = True
        a = SelfHealthAgent(rig.cfg, rig.db, rig.disp, dbx, rep, rig.stop, stall_monitor=mon)
        a._stall_tick()
        assert a.run_once()["escalations"] == 0
        rep.report.assert_not_called()

    def test_watchdog_leaves_the_jobs_alone(self, rig):
        """A day into the pause: nothing timed out, no retry spent."""
        jid = _job(rig, f"{ROOT}/A/a.mp4")
        conn = rig.db._get_connection()
        conn.execute("UPDATE jobs SET state_changed_at = ?",
                     ((datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S"),))
        conn.commit()
        rig.disp.pause_downloads()
        wd = Watchdog(rig.cfg, rig.db, rig.stop, workers=[_worker(rig)], disk_budget=rig.budget)
        wd._check_timeouts()
        wd._check_retry_ready()
        wd._check_failed_revive()
        j = rig.db.get_job(jid)
        assert (j.state, j.retry_count) == (JobState.NEW, 0)

    def test_telemetry_says_so_without_the_address(self, rig, mon):
        p = StatusPublisher(rig.cfg, rig.db, rig.stop, rig.cfg.log_dir, "tok",
                            stall_monitor=mon, dispatcher=rig.disp)
        assert p._pipeline_line() == "`moving or caught up`"
        rig.disp.pause_downloads(3 * H, by="curl/8 (192.168.0.7)")
        assert p._pipeline_line() == (
            "**downloads paused** for 0.0 h by curl/8, 3.0 h left; encoding and uploads continue")
        rig.disp.pause(by="me")
        assert p._pipeline_line().startswith("**paused** for 0.0 h by me")
        assert "downloads paused" in p._pipeline_line()


# ----------------------------------------------------------------- API


@pytest.fixture
def http(rig, monkeypatch):
    rig.cfg.api.port = 0
    api = ApiServer(config=rig.cfg, db=rig.db, dispatcher=rig.disp,
                    scan_trigger=threading.Event(), started_at_epoch=time.time() - 9999)
    monkeypatch.setattr(api_mod, "_enumerate_lan_addresses", lambda p: [])
    srv = api_mod.ThreadingHTTPServer(("127.0.0.1", 0), api_mod._build_handler(api))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(method, path, **headers):
        req = urllib.request.Request(f"http://127.0.0.1:{srv.server_port}{path}",
                                     method=method, headers=headers)
        try:
            with opener.open(req, timeout=5) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, None

    call.api = api
    yield call
    srv.shutdown()


class TestApi:
    def test_pause_and_resume_downloads(self, rig, http):
        code, r = http("POST", "/api/pause-downloads?hours=3")
        assert code == 200 and r["ok"] and r["downloads_paused"] is True
        assert 3 * H - 5 < r["download_pause_remaining_sec"] <= 3 * H
        code, r = http("POST", "/api/pause-downloads?hours=3")
        assert r["download_pause_remaining_sec"] <= 3 * H          # set, not 6h
        assert "Python-urllib" in rig.disp.download_paused_by

        assert http("POST", "/api/pause-downloads?seconds=90")[1][
            "download_pause_remaining_sec"] <= 90
        assert http("POST", "/api/pause-downloads")[1]["download_pause_remaining_sec"] is None
        assert http("POST", "/api/resume-downloads") == (200, {"ok": True, "downloads_paused": False})
        assert not rig.disp.is_download_paused()

    def test_full_pause_endpoints_are_unchanged(self, rig, http):
        http("POST", "/api/pause-downloads?hours=1")
        http("POST", "/api/pause?hours=3")
        code, r = http("POST", "/api/pause?hours=3")
        assert set(r) == {"ok", "paused", "pause_remaining_sec"}
        assert 6 * H - 5 < r["pause_remaining_sec"] <= 6 * H       # still stacks
        assert http("POST", "/api/resume") == (200, {"ok": True, "paused": False})
        assert rig.disp.is_download_paused()

    def test_status_fields(self, rig, http):
        before = http("GET", "/api/status")[1]["dispatcher"]
        assert before["downloads_paused"] is False
        assert before["download_pause_remaining_sec"] is None
        assert {"paused", "pause_remaining_sec", "download", "transcode", "upload",
                "active"} <= set(before)
        rig.disp.pause_downloads(3 * H)
        now = http("GET", "/api/status")[1]["dispatcher"]
        assert now["downloads_paused"] is True and now["paused"] is False
        assert 3 * H - 5 < now["download_pause_remaining_sec"] <= 3 * H

    @pytest.mark.parametrize("route", ["/api/pause-downloads", "/api/resume-downloads"])
    def test_needs_the_token_like_the_full_pause(self, rig, http, route):
        rig.cfg.api.access_token = "s3cret"
        rig.disp.pause_downloads(H, by="before")
        assert http("POST", route)[0] == http("POST", "/api/pause")[0] == 401
        assert rig.disp.download_paused_by == "before" and not rig.disp.is_paused()
        assert http("POST", route, Authorization="Bearer s3cret")[0] == 200


class TestStatusCard:
    def _card(self, http):
        return http("GET", "/api/lighthouse")[1]

    def test_says_what_stopped_what_goes_on_and_until_when(self, rig, http):
        rig.disp.pause_downloads(3 * H, by="curl/8 (127.0.0.1)")
        c = self._card(http)
        assert (c["status"], c["headline"]) == ("yellow", "Downloads paused")
        assert "Encoding and uploads continue" in c["detail"]
        assert "by curl/8 (127.0.0.1)" in c["detail"]
        assert "Downloads resume by themselves in 2h 59m" in c["detail"]
        rig.disp.pause_downloads()
        assert "Click Resume downloads" in self._card(http)["detail"]

    def test_a_long_pause_does_not_read_as_stuck(self, rig, http, monkeypatch):
        """Everything on disk encoded, 6 hours without finishing a job."""
        monkeypatch.setattr(rig.db, "get_folder_census_totals", lambda root: {
            "pending_bytes": 10 ** 12, "pending_count": 9, "done_count": 0, "matching_rows": 1})
        assert self._card(http)["headline"] == "Stuck"
        rig.disp.pause_downloads()
        assert self._card(http)["headline"] == "Downloads paused"

    def test_full_pause_card_comes_first_and_mentions_the_other(self, rig, http):
        rig.disp.pause()
        plain = self._card(http)
        assert plain["headline"] == "Paused" and "ownloads" not in plain["detail"]
        rig.disp.pause_downloads()
        both = self._card(http)
        assert both["headline"] == "Paused"
        assert "Downloads are also paused on their own" in both["detail"]

    def test_a_real_stall_is_still_red(self, rig, http):
        from transcoder.stall import Stall
        http.api.daemon = SimpleNamespace(last_scan_error=None, stall_monitor=SimpleNamespace(
            check=lambda: Stall("idle", 0.0, "Stopped: nothing is moving", "x")))
        rig.disp.pause_downloads()
        assert self._card(http)["status"] == "red"
