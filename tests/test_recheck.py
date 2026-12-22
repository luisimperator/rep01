"""Second look at the videos marked unreadable without a reason (v8.6.2)."""
import shutil
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from tests.test_integrity import _make, cdn, needs_ffmpeg  # noqa: E402,F401

from transcoder import recheck as mod  # noqa: E402
from transcoder.config import Config  # noqa: E402
from transcoder.database import Database, JobState  # noqa: E402
from transcoder.recheck import CorruptRecheck, judge  # noqa: E402

OLD = "Probe failed: ffprobe failed: "


@pytest.fixture
def rig(tmp_path, monkeypatch):
    cfg = Config(dropbox_token="x", database_path=tmp_path / "db" / "t.db",
                 local_staging_dir=tmp_path / "s", log_dir=tmp_path / "l")
    cfg.database_path.parent.mkdir()
    db = Database(cfg.database_path)
    db.initialize()
    dbx = MagicMock()
    r = SimpleNamespace(cfg=cfg, db=db, dbx=dbx, stop=threading.Event(), tmp=tmp_path)
    r.paused = {"on": False}
    r.dl_paused = {"on": False}
    disp = SimpleNamespace(is_paused=lambda: r.paused["on"],
                           is_download_paused=lambda: r.dl_paused["on"])
    r.job = CorruptRecheck(cfg, db, dbx, r.stop, disp)
    r.job.BETWEEN_FILES_SEC = 0
    r.meta = {}
    dbx.get_metadata.side_effect = lambda p: r.meta.get(p)
    yield r
    r.stop.set()


def _bad(r, path, msg=OLD, rev="r1", size=100, exists=True):
    j = r.db.create_job(path, "r1", 100, "o")
    r.db.update_job_state(j.id, JobState.SKIPPED_CORRUPT, error_message=msg)
    conn = r.db._get_connection()
    conn.execute("UPDATE jobs SET state_changed_at = '2026-05-01 00:00:00' WHERE id = ?", (j.id,))
    conn.commit()
    if exists:
        r.meta[path] = SimpleNamespace(
            name=path.rsplit("/", 1)[1], rev=rev, size=size,
            client_modified=datetime(2026, 4, 1), server_modified=datetime(2026, 4, 2))
    return j.id


@needs_ffmpeg
def test_real_files_get_the_right_verdict(rig, cdn, monkeypatch):  # noqa: F811
    for k in ("http_proxy", "HTTP_PROXY"):
        monkeypatch.delenv(k, raising=False)
    t = rig.tmp
    _make(t / "good.mp4", 2)
    _make(t / "hevc.mp4", 2, "libx265")
    (t / "cut.mp4").write_bytes((t / "good.mp4").read_bytes()[:5000])
    rig.dbx.get_temporary_link.side_effect = cdn.get_temporary_link.side_effect
    ids = {n: _bad(rig, f"/A/{n}.mp4", rev="r9", size=777)
           for n in ("good", "hevc", "cut", "missing_link")}
    ids["gone"] = _bad(rig, "/A/gone.mp4", exists=False)
    ids["fork"] = _bad(rig, "/A/._cam.mp4")
    ids["empty"] = _bad(rig, "/A/empty.mp4", size=0)
    left = rig.job.run_pass()

    got = {n: rig.db.get_job(i) for n, i in ids.items()}
    good = got["good"]
    assert (good.state, good.dropbox_rev, good.dropbox_size, good.error_message) == (
        JobState.NEW, "r9", 777, None)
    assert got["hevc"].state == JobState.SKIPPED_HEVC
    assert got["gone"].state == JobState.SKIPPED_NOT_FOUND
    assert "never finished" in got["cut"].error_message
    assert "sidecar" in got["fork"].error_message
    assert "empty" in got["empty"].error_message
    assert {got[n].state for n in ("cut", "fork", "empty")} == {JobState.SKIPPED_CORRUPT}
    # A 404 on the link says nothing about the file.
    assert left == 1 and got["missing_link"].error_message == OLD
    assert rig.job.tally()["fine, back in line"] == 1 and sum(rig.job.tally().values()) == 6


class TestNoLoops:
    def test_a_second_failure_after_the_recheck_is_final(self, rig, monkeypatch):
        """Header fine, body broken: must not be downloaded for ever."""
        monkeypatch.setattr(rig.job, "_probe", lambda p: ("ok", "h264"))
        i = _bad(rig, "/A/a.mp4")
        rig.db.set_setting(rig.job._CUTOFF, "2026-12-01 00:00:00")
        rig.job.run_pass()
        assert rig.db.get_job(i).state == JobState.NEW
        rig.db.update_job_state(i, JobState.SKIPPED_CORRUPT,
                                error_message="Probe failed: ffprobe failed: moov atom not found")
        assert rig.job.run_pass() == 0
        assert rig.db.get_job(i).state == JobState.SKIPPED_CORRUPT

    def test_judged_files_are_not_opened_again(self, rig, monkeypatch):
        calls = []
        monkeypatch.setattr(rig.job, "_probe", lambda p: calls.append(p) or ("bad", "x"))
        _bad(rig, "/A/a.mp4")
        rig.job.run_pass()
        rig.job.run_pass()
        assert calls == ["/A/a.mp4"]

    def test_only_unexplained_verdicts_are_touched(self, rig, monkeypatch):
        monkeypatch.setattr(rig.job, "_probe", lambda p: ("ok", "h264"))
        cut = _bad(rig, "/A/cut.mp4", msg="Output truncated despite software decode: Duration mismatch")
        busy_old = _bad(rig, "/A/busy.mp4")
        rig.db.create_job("/A/busy.mp4", "r2", 100, "o")
        rig.job.run_pass()
        assert rig.db.get_job(cut).state == JobState.SKIPPED_CORRUPT
        assert rig.db.get_job(busy_old).state == JobState.SKIPPED_CORRUPT


def test_dropbox_down_gives_up_the_pass_and_keeps_the_rows(rig):
    ids = [_bad(rig, f"/A/{i}.mp4") for i in range(30)]
    rig.dbx.get_metadata.side_effect = ConnectionError("down")
    assert rig.job.run_pass() == 30
    assert rig.dbx.get_metadata.call_count == 20
    assert {rig.db.get_job(i).error_message for i in ids} == {OLD}


@pytest.mark.parametrize("which", ["paused", "dl_paused"])
def test_holds_while_paused_and_stops_on_shutdown(rig, monkeypatch, which):
    monkeypatch.setattr(rig.job, "_probe", lambda p: ("bad", "x"))
    _bad(rig, "/A/a.mp4")
    getattr(rig, which)["on"] = True
    t = threading.Thread(target=rig.job.run_pass, daemon=True)
    t.start()
    time.sleep(0.3)
    assert t.is_alive() and not rig.dbx.get_metadata.called
    rig.stop.set()
    t.join(2)
    assert not t.is_alive()


def test_temporary_link_never_reaches_db_or_log(rig, monkeypatch, caplog):
    # "tcp" in the random part must not read as a network error either.
    link = "https://dl.dropboxusercontent.com/tcp-secret-token/x"
    rig.dbx.get_temporary_link.return_value = link
    monkeypatch.setattr(mod.subprocess, "run", lambda *a, **k: SimpleNamespace(
        returncode=1, stdout="", stderr=f"[mov] moov atom not found\n{link}: Invalid data found"))
    i = _bad(rig, "/A/a.mp4")
    with caplog.at_level("DEBUG"):
        rig.job.run_pass()
    assert "never finished" in rig.db.get_job(i).error_message
    assert "secret-token" not in caplog.text + rig.db.get_job(i).error_message


@pytest.mark.parametrize("err", [
    "HTTP error 403 Forbidden", "Connection refused", "Connection timed out",
    "Stream ends prematurely at 100, should be 900\n<file>: Invalid data found", "", "odd"])
def test_network_trouble_is_no_verdict(err):
    assert judge(1, "", err)[0] == "unknown"


def test_no_video_track_is_a_verdict():
    assert judge(0, '{"streams":[{"codec_type":"audio","codec_name":"aac"}]}', "") == (
        "bad", "no video track")
