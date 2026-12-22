"""What the HEAVY7 log of 2026-12-03..22 showed, turned into tests (v8.6.1)."""
import logging
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import api as api_mod  # noqa: E402
from transcoder import prober, reorganize, self_health, utils  # noqa: E402
from transcoder.cold_sweep import run_cold_sweep  # noqa: E402
from transcoder.config import Config  # noqa: E402
from transcoder.database import Database, JobState  # noqa: E402
from transcoder.dispatcher import DOWNLOAD_STATES, JobDispatcher, recency_key  # noqa: E402
from transcoder.dropbox_client import DropboxFileInfo  # noqa: E402
from transcoder.scanner import Scanner  # noqa: E402
from transcoder.workers import TranscodeWorker, UploadWorker  # noqa: E402

ROOT = "/HeavyDrops"
NOW = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def _f(path, rev="r1", size=100, age_h=48.0):
    when = NOW - timedelta(hours=age_h)
    return DropboxFileInfo(path=path, name=path.rsplit("/", 1)[1], size=size, rev=rev,
                           server_modified=when, client_modified=when)


@pytest.fixture
def rig(tmp_path):
    cfg = Config(dropbox_token="x", dropbox_root=ROOT, local_staging_dir=tmp_path / "s",
                 log_dir=tmp_path / "l", database_path=tmp_path / "t.db")
    db = Database(cfg.database_path)
    db.initialize()
    files = {}
    dbx = MagicMock()
    dbx.get_metadata.side_effect = lambda p: files.get(p)
    dbx.file_exists.side_effect = lambda p: p in files
    dbx.list_folder.side_effect = lambda p, recursive=False: [
        f for f in files.values()
        if f.path.rsplit("/", 1)[0] == p or (recursive and f.path.startswith(p + "/"))]
    return SimpleNamespace(cfg=cfg, db=db, dbx=dbx, files=files, tmp=tmp_path,
                           scan=Scanner(cfg, db, dbx))


def _stage(rig, job_id, name="input.mp4", size=100):
    d = rig.cfg.local_staging_dir / f"job_{job_id}"
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_bytes(b"x" * size)
    return d


# ------------------------------------------------ 1.45 TB stuck on the disk


class TestDownloadedFilesAreNotForgotten:
    def test_restart_does_not_send_them_behind_the_backlog(self, rig):
        """18 thousand jobs ahead, disk full, inputs already here."""
        for i in range(600):
            rig.db.create_job(f"{ROOT}/Big/{i}.mp4", "r", 100, "o")
        job = rig.db.create_job(f"{ROOT}/Z/cam.mp4", "r", 100, "o")
        d = _stage(rig, job.id)
        rig.db.update_job_state(job.id, JobState.DOWNLOADED,
                                local_input_path=str(d / "input.mp4"))
        rig.db.recover_active_jobs()                           # daemon restarts
        rig.db.update_job_state(job.id, JobState.NEW)          # backoff is over
        disp = JobDispatcher(rig.cfg, rig.db, threading.Event())
        disp._adopt_downloaded()
        got = rig.db.get_job(job.id)
        assert got.state == JobState.DOWNLOADED
        assert Path(got.local_input_path) == d / "input.mp4"
        assert rig.db.count_jobs(JobState.NEW) == 600

    def test_incomplete_or_foreign_files_are_left_alone(self, rig):
        short = rig.db.create_job(f"{ROOT}/A/a.mp4", "r", 100, "o")
        part = rig.db.create_job(f"{ROOT}/A/b.mp4", "r", 100, "o")
        done = rig.db.create_job(f"{ROOT}/A/c.mp4", "r", 100, "o", state=JobState.DONE)
        busy = rig.db.create_job(f"{ROOT}/A/d.mp4", "r", 100, "o")
        _stage(rig, short.id, size=40)
        _stage(rig, part.id, name="input.mp4.partial")
        _stage(rig, done.id)
        _stage(rig, busy.id)
        disp = JobDispatcher(rig.cfg, rig.db, threading.Event())
        disp._active_set.add(busy.id)                          # a worker has it
        disp._adopt_downloaded()
        assert [rig.db.get_job(j.id).state for j in (short, part, done, busy)] == [
            JobState.NEW, JobState.NEW, JobState.DONE, JobState.NEW]


# ------------------------------------------------ re-exported files


class TestReexportedFiles:
    P = f"{ROOT}/Podfactory/ep/render/v.mp4"
    OUT = f"{ROOT}/Podfactory/ep/render/h265/v.mp4"

    def _until_stable(self, rig, info):
        """Two checks far enough apart, as two scans would do."""
        for _ in range(3):
            r = rig.scan._process_file(info, False, rig.cfg.stability_profiles.steady)
            conn = rig.db._get_connection()
            conn.execute("UPDATE stability_checks SET check_time = datetime(check_time, '-1 hour')")
            conn.commit()
            if r != "waiting_stable":
                return r
        return r

    def test_new_version_replaces_the_one_waiting_in_line(self, rig):
        old = rig.db.create_job(self.P, "r1", 100, self.OUT)
        d = _stage(rig, old.id)
        assert self._until_stable(rig, _f(self.P, "r2", 250)) == "new"
        got = rig.db.get_job(old.id)
        assert (got.dropbox_rev, got.dropbox_size, got.state) == ("r2", 250, JobState.NEW)
        assert not d.exists()

    def test_a_job_being_worked_on_is_not_touched(self, rig):
        old = rig.db.create_job(self.P, "r1", 100, self.OUT)
        rig.db.update_job_state(old.id, JobState.DOWNLOADING)
        d = _stage(rig, old.id)
        assert rig.db.create_job(self.P, "r2", 250, self.OUT) is None
        assert rig.db.get_job(old.id).dropbox_rev == "r1" and d.exists()

    def test_parked_jobs_come_back_at_the_current_revision(self, rig):
        parked = {}
        for name in ("settled", "fresh", "gone"):
            j = rig.db.create_job(f"{ROOT}/A/{name}.mp4", "r1", 100, "o")
            rig.db.update_job_state(j.id, JobState.STABLE_WAIT)
            _stage(rig, j.id)
            parked[name] = j.id
        rig.files[f"{ROOT}/A/settled.mp4"] = _f(f"{ROOT}/A/settled.mp4", "r7", 300, age_h=2)
        rig.files[f"{ROOT}/A/fresh.mp4"] = _f(f"{ROOT}/A/fresh.mp4", "r8", 300, age_h=0.01)
        rig.scan._requeue_parked()
        s = rig.db.get_job(parked["settled"])
        assert (s.state, s.dropbox_rev, s.dropbox_size) == (JobState.NEW, "r7", 300)
        assert not (rig.cfg.local_staging_dir / f"job_{s.id}").exists()
        assert rig.db.get_job(parked["fresh"]).state == JobState.STABLE_WAIT
        assert rig.db.get_job(parked["gone"]).state == JobState.SKIPPED_NOT_FOUND

    def test_parked_job_already_covered_by_a_newer_one_is_closed(self, rig):
        a = rig.db.create_job(self.P, "r1", 100, self.OUT)
        rig.db.update_job_state(a.id, JobState.STABLE_WAIT)
        rig.db.create_job(self.P, "r2", 100, self.OUT, state=JobState.DONE)
        rig.files[self.P] = _f(self.P, "r2")
        rig.scan._requeue_parked()
        assert rig.db.get_job(a.id).state == JobState.SKIPPED_ALREADY_EXISTS

    def test_every_delta_scan_looks_at_parked_jobs(self, rig):
        j = rig.db.create_job(self.P, "r1", 100, self.OUT)
        rig.db.update_job_state(j.id, JobState.STABLE_WAIT)
        rig.files[self.P] = _f(self.P, "r2")
        rig.dbx.list_folder_delta.return_value = iter(())
        rig.db.get_scan_state(ROOT)
        rig.db.save_scan_cursor("c", 1)
        rig.db.mark_bulk_complete()
        rig.scan.scan()
        assert rig.db.get_job(j.id).state == JobState.NEW

    def test_old_conversion_does_not_hide_the_new_export(self, rig):
        rig.files[self.OUT] = _f(self.OUT, "h", age_h=24)
        assert self._until_stable(rig, _f(self.P, "r2", age_h=1)) == "new"

    def test_up_to_date_conversion_still_skips(self, rig):
        rig.files[self.OUT] = _f(self.OUT, "h", age_h=1)
        assert self._until_stable(rig, _f(self.P, "r1", age_h=24)) == "skipped_exists"

    def test_encoded_from_an_old_version_is_not_uploaded(self, rig, tmp_path):
        job = rig.db.create_job(self.P, "r1", 100, self.OUT)
        out = tmp_path / "o.mp4"
        out.write_bytes(b"old")
        rig.db.update_job_state(job.id, JobState.UPLOADING, local_output_path=str(out))
        rig.files[self.P] = _f(self.P, "r2")
        w = UploadWorker(0, rig.cfg, rig.db, rig.dbx, threading.Event(),
                         JobDispatcher(rig.cfg, rig.db, threading.Event()))
        w.process_job(rig.db.get_job(job.id))
        rig.dbx.upload_file.assert_not_called()
        assert rig.db.get_job(job.id).state == JobState.STABLE_WAIT


class TestSwapNeverUsesAnOldConversion:
    """The swap paired files by name: old H.265 in, new export deleted."""

    def _tree(self, rig, original_age, output_age):
        p = f"{ROOT}/Cold/render"
        rig.files[f"{p}/v.mp4"] = _f(f"{p}/v.mp4", "r2", age_h=original_age)
        rig.files[f"{p}/h265/v.mp4"] = _f(f"{p}/h265/v.mp4", "h", age_h=output_age)
        return p

    @pytest.mark.parametrize("original,output,swapped", [
        (5000, 4000, True), (4000, 5000, False), (4000.1, 4000, True), (4000, 4000.1, True)])
    def test_folder_and_tree_agree(self, rig, original, output, swapped):
        p = self._tree(rig, original, output)
        one = reorganize.find_unreorganized_pairs_in_folder(rig.dbx, p)
        tree = reorganize.find_unreorganized_pairs(rig.dbx, ROOT)
        assert (len(one), len(tree)) == ((1, 1) if swapped else (0, 0))

    def test_cold_sweep_leaves_it_and_converts_the_new_version(self, rig):
        p = self._tree(rig, 4000, 5000)
        skipped = rig.db.create_job(f"{p}/v.mp4", "r2", 100, "o",
                                    state=JobState.SKIPPED_ALREADY_EXISTS)
        res = run_cold_sweep(rig.cfg, rig.db, rig.dbx)
        assert res.status == "done" and res.swapped_pairs == 0
        assert "re-exported" in res.deferred[0]["reason"]
        rig.dbx.move_file.assert_not_called()
        assert rig.db.get_job(skipped.id).state == JobState.NEW

    def test_a_version_we_did_convert_is_not_queued_every_night(self, rig):
        p = self._tree(rig, 4000, 5000)
        done = rig.db.create_job(f"{p}/v.mp4", "r2", 100, "o", state=JobState.DONE)
        run_cold_sweep(rig.cfg, rig.db, rig.dbx)
        assert rig.db.get_job(done.id).state == JobState.DONE
        rig.dbx.move_file.assert_not_called()


# ------------------------------------------------ queue order


class TestCameraFilesBeforeExports:
    def _job(self, path, h):
        return SimpleNamespace(dropbox_path=path, source_modified=NOW - timedelta(hours=h),
                               created_at=NOW)

    def test_key(self):
        iso = self._job("/Podfactory/ep/video/Video ISO Files/c1.mp4", 90)
        new_render = self._job("/Podfactory/ep/Render/v9.mp4", 1)
        rendering = self._job("/Podfactory/rendering tips/c.mp4", 95)
        assert sorted([new_render, rendering, iso], key=recency_key) == [iso, rendering, new_render]

    def test_a_flood_of_exports_does_not_push_isos_out(self, rig):
        for i in range(80):
            rig.db.create_job(f"{ROOT}/Podfactory/ep/render/v{i}.mp4", "r", 100, "o",
                              source_modified=NOW)
        iso = rig.db.create_job(f"{ROOT}/Podfactory/ep/video/c1.mp4", "r", 100, "o",
                                source_modified=NOW - timedelta(days=3))
        disp = JobDispatcher(rig.cfg, rig.db, threading.Event())
        disp._refill(disp.download_q, DOWNLOAD_STATES, prioritize_folder=True)
        assert disp.download_q.get_nowait().id == iso.id


# ------------------------------------------------ ffprobe


class TestProbeVerdicts:
    def _probe(self, tmp_path, monkeypatch, **result):
        f = tmp_path / "v.mp4"
        f.write_bytes(b"x")
        if "raises" in result:
            def run(*a, **k):
                raise result["raises"]
        else:
            def run(*a, **k):
                return SimpleNamespace(**result)
        monkeypatch.setattr(prober.subprocess, "run", run)
        return f

    def test_timeout_and_silent_death_are_retried_not_condemned(self, rig, tmp_path, monkeypatch):
        for result in ({"raises": subprocess.TimeoutExpired("ffprobe", 180)},
                       {"returncode": 1, "stdout": "", "stderr": ""}):
            f = self._probe(tmp_path, monkeypatch, **result)
            job = rig.db.create_job(f"{ROOT}/A/{len(result)}.mp4", "r", 1, "o")
            rig.db.update_job_state(job.id, JobState.DOWNLOADED, local_input_path=str(f))
            w = TranscodeWorker(0, rig.cfg, rig.db, threading.Event(), MagicMock())
            w.process_job(rig.db.get_job(job.id))
            assert rig.db.get_job(job.id).state == JobState.RETRY_WAIT

    def test_a_real_verdict_still_condemns(self, tmp_path, monkeypatch):
        f = self._probe(tmp_path, monkeypatch, returncode=1, stdout="",
                        stderr="moov atom not found")
        with pytest.raises(prober.ProbeError, match="moov atom") as e:
            prober.probe_video(f)
        assert not isinstance(e.value, prober.ProbeNotRun)

    def test_old_timeouts_are_requeued(self, rig):
        j = rig.db.create_job(f"{ROOT}/A/a.mp4", "r", 1, "o")
        rig.db.update_job_state(j.id, JobState.SKIPPED_CORRUPT,
                                error_message="Probe failed: ffprobe timeout after 60s")
        k = rig.db.create_job(f"{ROOT}/A/b.mp4", "r", 1, "o")
        rig.db.update_job_state(k.id, JobState.SKIPPED_CORRUPT,
                                error_message="Probe failed: ffprobe failed: ")
        assert rig.db.corrupt_reasons() == {"ffprobe timeout": 1, "unreadable file": 1}
        assert rig.db.requeue_short_clip_skips() == 1
        assert rig.db.get_job(j.id).state == JobState.NEW

    def test_no_subprocess_reads_text_in_the_windows_code_page(self):
        """'Á' and 'Í' in a video's tags killed the reader thread 8309 times."""
        import re
        for f in (Path(utils.__file__).parent).glob("*.py"):
            for m in re.finditer(r"text=True[^)]{0,90}", f.read_text(encoding="utf-8")):
                assert "encoding=" in m.group(0), f"{f.name}: {m.group(0)}"


# ------------------------------------------------ pause, dashboard, network


class TestPauseIsAccountedFor:
    def test_log_says_who_and_for_how_long(self, rig, caplog):
        d = JobDispatcher(rig.cfg, rig.db, threading.Event())
        with caplog.at_level(logging.INFO, logger="transcoder.dispatcher"):
            d.pause(2 * 3600, by="curl/8.5.0 (172.20.0.2)")
            first = d.paused_since
            d.pause(2 * 3600, by="a browser (127.0.0.1)")
            assert d.paused_since == first
            d.paused_since -= 3 * 3600
            d.resume(by="a browser (127.0.0.1)")
        text = caplog.text
        assert "PAUSED by curl/8.5.0 (172.20.0.2) — resumes by itself in 2.0 h" in text
        assert "resumes by itself in 4.0 h" in text
        assert "RESUMED by a browser (127.0.0.1) after 3.0 h paused" in text
        assert d.paused_since is None

    def test_card_shows_it(self, rig):
        d = JobDispatcher(rig.cfg, rig.db, threading.Event())
        d.pause(by="curl/8.5.0 (172.20.0.2)")
        d.paused_since -= 5 * 3600
        p = api_mod._lighthouse_payload(SimpleNamespace(
            config=rig.cfg, db=rig.db, dispatcher=d, started_at_epoch=0, daemon=None))
        assert p["headline"] == "Paused" and "5h" in p["detail"]
        assert "curl/8.5.0" in p["detail"]


def test_expired_totals_never_make_a_request_wait():
    a = SimpleNamespace()
    assert api_mod._cached_totals(a, ("k",), lambda: 1) == 1
    a._totals_cache[("k",)]["at"] = 0.0
    release = threading.Event()

    def slow():
        release.wait(5)
        return 2

    t = time.monotonic()
    assert api_mod._cached_totals(a, ("k",), slow) == 1
    assert time.monotonic() - t < 1
    release.set()
    end = time.monotonic() + 5
    while a._totals_cache[("k",)]["value"] != 2 and time.monotonic() < end:
        time.sleep(0.01)
    assert a._totals_cache[("k",)]["value"] == 2


@pytest.mark.parametrize("mbps,ok", [(100, False), (10, False), (1000, True), (None, True)])
def test_slow_network_card_is_reported(mbps, ok, monkeypatch):
    monkeypatch.setattr(utils, "network_link_mbps", lambda: mbps)
    r = self_health.SelfHealthAgent._check_network_link(None)
    assert (r.ok, r.needs_human) == (ok, not ok)


def test_link_speed_parsing(monkeypatch):
    monkeypatch.setattr(utils.sys, "platform", "win32")
    for out, want in (("1000000000\r\n", 1000), ("100000000", 100), ("", None), ("x", None)):
        monkeypatch.setattr(utils.subprocess, "run",
                            lambda *a, _o=out, **k: SimpleNamespace(stdout=_o))
        assert utils.network_link_mbps() == want
