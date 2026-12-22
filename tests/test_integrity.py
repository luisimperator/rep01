"""The original only goes away after its replacement was really checked (v8.6.0)."""
import hashlib
import http.server
import re
import shutil
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import reorganize, verify  # noqa: E402
from transcoder.database import Database, JobState  # noqa: E402
from transcoder.dropbox_client import DropboxClient  # noqa: E402
from transcoder.prober import (  # noqa: E402
    max_duration_drift,
    validate_output,
    was_short_clip_false_positive,
)
from transcoder.workers import (  # noqa: E402
    AudioTranscoder,
    DownloadPaused,
    DownloadWorker,
    TranscodeWorker,
    UploadWorker,
)

needs_ffmpeg = pytest.mark.skipif(
    not (shutil.which("ffmpeg") and shutil.which("ffprobe")), reason="ffmpeg missing",
)


def _hash(data: bytes) -> str:
    """Dropbox content_hash, written independently of the client."""
    n = 4 * 1024 * 1024
    return hashlib.sha256(b"".join(
        hashlib.sha256(data[i:i + n]).digest() for i in range(0, len(data), n)
    )).hexdigest()


def _make(path: Path, sec: float, codec="libx264", audio=True) -> Path:
    cmd = ["ffmpeg", "-v", "error", "-y",
           "-f", "lavfi", "-i", f"testsrc=size=160x90:rate=30:duration={sec}"]
    if audio:
        cmd += ["-f", "lavfi", "-i", f"sine=duration={sec}", "-c:a", "aac"]
    if codec == "libx265":
        cmd += ["-x265-params", "log-level=error"]
    subprocess.run(cmd + ["-pix_fmt", "yuv420p", "-c:v", codec, str(path)], check=True)
    return path


# ---------------------------------------------------------------- duration rule


class TestDurationRule:
    @pytest.mark.parametrize("expected,limit", [
        (1.5, 0.25),       # a frame or two on a short clip is fine
        (0.1, 0.05),       # never more than half of a tiny one
        (100, 1.0),        # 1% in the middle
        (7200, 2.0),       # a 2h recording can't lose 72s any more
    ])
    def test_limits(self, expected, limit):
        assert max_duration_drift(expected) == pytest.approx(limit)

    # Real verdicts taken from the incident reports.
    @pytest.mark.parametrize("msg,healthy", [
        ("expected 1.5s, got 1.4s (diff 0.0s > 0.0s)", True),
        ("expected 4.0s, got 4.0s (diff 0.0s > 0.0s)", True),
        ("expected 0.5s, got 0.5s (diff 0.0s > 0.0s)", True),
        ("expected 16.8s, got 16.1s (diff 0.7s > 0.2s)", False),
        ("expected 19.9s, got 18.9s (diff 1.0s > 0.2s)", False),
        ("expected 4178.7s, got 2157.4s (diff 2021.4s > 41.8s)", False),
    ])
    def test_old_verdicts(self, msg, healthy):
        full = f"Output truncated despite software decode: Duration mismatch: {msg}"
        assert was_short_clip_false_positive(full) is healthy

    def test_other_errors_are_not_requeued(self):
        assert not was_short_clip_false_positive("Probe failed: moov atom not found")
        assert not was_short_clip_false_positive(None)

    @needs_ffmpeg
    def test_one_frame_short_clip_passes(self, tmp_path):
        out = _make(tmp_path / "o.mp4", 3.0, "libx265")
        assert validate_output(out, 3.0 + 1 / 30) == (True, None)

    @needs_ffmpeg
    def test_three_seconds_missing_fails_on_a_long_file(self, tmp_path):
        out = _make(tmp_path / "o.mp4", 5.0, "libx265")
        ok, why = validate_output(out, 8.0)
        assert not ok and "Duration mismatch" in why

    @needs_ffmpeg
    def test_all_frames_present_beats_a_wrong_header_duration(self, tmp_path):
        out = _make(tmp_path / "o.mp4", 5.0, "libx265")
        assert validate_output(out, 8.0, expected_frames=150)[0]
        assert not validate_output(out, 8.0, expected_frames=240)[0]


class TestRequeueShortClips:
    def _db(self, tmp_path):
        db = Database(tmp_path / "t.db")
        db.initialize()
        return db

    def _corrupt(self, db, path, msg):
        job = db.create_job(path, "r1", 10, "o")
        db.update_job_state(job.id, JobState.SKIPPED_CORRUPT, error_message=msg)
        return job.id

    def test_only_the_false_positives_come_back(self, tmp_path):
        db = self._db(tmp_path)
        pre = "Output truncated despite software decode: Duration mismatch: "
        good = self._corrupt(db, "/a.mp4", pre + "expected 1.5s, got 1.5s (diff 0.0s > 0.0s)")
        bad = self._corrupt(db, "/b.mp4", pre + "expected 4178.7s, got 2157.4s (diff 2021.4s > 41.8s)")
        other = self._corrupt(db, "/c.mp4", "Probe failed: x")
        assert db.requeue_short_clip_skips() == 1
        assert db.get_job(good).state == JobState.NEW
        assert db.get_job(bad).state == JobState.SKIPPED_CORRUPT
        assert db.get_job(other).state == JobState.SKIPPED_CORRUPT
        assert db.requeue_short_clip_skips() == 0

    def test_skips_a_path_already_in_flight(self, tmp_path):
        db = self._db(tmp_path)
        old = self._corrupt(db, "/a.mp4", "Duration mismatch: expected 1.5s, got 1.5s (diff 0.0s > 0.0s)")
        db.create_job("/a.mp4", "r2", 10, "o")
        assert db.requeue_short_clip_skips() == 0
        assert db.get_job(old).state == JobState.SKIPPED_CORRUPT


# ---------------------------------------------------------------- transfers


def _client() -> DropboxClient:
    return object.__new__(DropboxClient)


def _worker(cls, name):
    w = object.__new__(cls)
    threading.Thread.__init__(w, name=name, daemon=True)
    w.stop_event = threading.Event()
    w.dispatcher = MagicMock()
    w.dispatcher.is_paused.return_value = False
    w.dispatcher.is_download_paused.return_value = False
    w.db, w.config = MagicMock(), MagicMock()
    w._progress_marker = None
    w.dropbox = MagicMock()
    w.dropbox.compute_content_hash.side_effect = _client().compute_content_hash
    return w


class TestDownloadHash:
    DATA = b"x" * (9 * 1024 * 1024 + 7)

    def _run(self, tmp_path, on_disk, remote=None, rev="r1", paused=False):
        w = _worker(DownloadWorker, "downloader-0")
        w.dispatcher.is_paused.return_value = paused
        w.dropbox.get_metadata.return_value = SimpleNamespace(
            rev=rev, content_hash=remote or _hash(self.DATA))
        p = tmp_path / "input.mp4.partial"
        p.write_bytes(on_disk)
        job = SimpleNamespace(id=1, dropbox_path="/a.mp4", dropbox_rev="r1")
        return p, lambda: w._verify_download(job, p)

    def test_good_file_is_kept(self, tmp_path):
        p, go = self._run(tmp_path, self.DATA)
        go()
        assert p.exists()

    def test_one_wrong_byte_same_size_is_discarded(self, tmp_path):
        p, go = self._run(tmp_path, self.DATA[:-1] + b"y")
        with pytest.raises(ValueError, match="content hash"):
            go()
        assert not p.exists()

    def test_pause_interrupts_and_keeps_the_file(self, tmp_path):
        p, go = self._run(tmp_path, self.DATA, paused=True)
        with pytest.raises(DownloadPaused):
            go()
        assert p.exists()

    def test_changed_on_dropbox_is_left_to_the_rev_check(self, tmp_path):
        p, go = self._run(tmp_path, b"old", rev="r2")
        go()
        assert p.exists()

    def _inner(self, tmp_path, on_disk):
        """_download_job_inner with a complete partial already on disk."""
        w = _worker(DownloadWorker, "downloader-0")
        w.config.local_staging_dir = tmp_path
        w._preflight_hevc_check = lambda *a: False
        w._make_progress_callback = lambda job: None
        w.scanner = MagicMock()
        d = tmp_path / "job_1"
        d.mkdir()
        (d / "input.mp4.partial").write_bytes(on_disk)
        seen = []
        w.dropbox.download_file_with_rev_check.side_effect = (
            lambda path, local, **k: seen.append(local.stat().st_size))
        w.dropbox.get_metadata.return_value = SimpleNamespace(
            rev="r1", content_hash=_hash(self.DATA))
        job = SimpleNamespace(id=1, dropbox_path="/a.mp4", dropbox_rev="r1",
                              dropbox_size=len(self.DATA))
        return d, seen, lambda: w._download_job_inner(job)

    def test_complete_partial_is_checked_not_downloaded_again(self, tmp_path):
        """Interrupted while hashing: the next run must reuse all the bytes."""
        d, seen, go = self._inner(tmp_path, self.DATA)
        go()
        assert seen == [len(self.DATA)]
        assert (d / "input.mp4").read_bytes() == self.DATA

    def test_damaged_download_never_reaches_the_encoder(self, tmp_path):
        d, _seen, go = self._inner(tmp_path, self.DATA[:-1] + b"y")
        with pytest.raises(ValueError, match="content hash"):
            go()
        assert not (d / "input.mp4").exists()


class TestUploadHash:
    def test_bad_upload_is_removed_and_fails(self, tmp_path):
        w = _worker(UploadWorker, "uploader-0")
        f = tmp_path / "o.mp4"
        f.write_bytes(b"abc")
        with pytest.raises(ValueError, match="does not match"):
            w._verify_upload(f, "/A/h265/o.mp4", SimpleNamespace(content_hash=_hash(b"abd")))
        w.dropbox.delete_file.assert_called_once_with("/A/h265/o.mp4")

    def test_good_upload_passes(self, tmp_path):
        w = _worker(UploadWorker, "uploader-0")
        f = tmp_path / "o.mp4"
        f.write_bytes(b"abc")
        w._verify_upload(f, "/A/h265/o.mp4", SimpleNamespace(content_hash=_hash(b"abc")))
        w.dropbox.delete_file.assert_not_called()


# ---------------------------------------------------------------- final delete


@pytest.fixture
def cdn(tmp_path):
    """Serves tmp_path with byte ranges, like a Dropbox temporary link."""
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            f = tmp_path / self.path.lstrip("/")
            if not f.exists():
                self.send_error(404)
                return
            data = f.read_bytes()
            m = re.match(r"bytes=(\d+)-(\d*)", self.headers.get("Range") or "")
            a = int(m[1]) if m else 0
            b = int(m[2]) + 1 if m and m[2] else len(data)
            self.send_response(206 if m else 200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Range", f"bytes {a}-{b - 1}/{len(data)}")
            self.send_header("Content-Length", str(b - a))
            self.end_headers()
            try:
                self.wfile.write(data[a:b])
            except OSError:
                pass

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    dbx = MagicMock()
    dbx.get_temporary_link.side_effect = (
        lambda path: f"http://127.0.0.1:{srv.server_port}/{Path(path).name}")
    yield dbx
    srv.shutdown()


@needs_ffmpeg
class TestSuccessorCheck:
    @pytest.fixture(autouse=True)
    def _no_proxy(self, monkeypatch):
        for k in ("http_proxy", "HTTP_PROXY"):
            monkeypatch.delenv(k, raising=False)

    def test_verdicts_on_real_files(self, tmp_path, cdn):
        _make(tmp_path / "orig.mp4", 10)
        _make(tmp_path / "good.mp4", 10, "libx265")
        _make(tmp_path / "short.mp4", 6, "libx265")
        _make(tmp_path / "mute.mp4", 10, "libx265", audio=False)
        _make(tmp_path / "h264.mp4", 10)
        (tmp_path / "junk.mp4").write_bytes(b"not a video" * 1000)
        check = verify.make_successor_check(cdn, "ffprobe")
        assert check("/h264/orig.mp4", "/good.mp4") == (verify.OK, "")
        assert check("/h264/orig.mp4", "/short.mp4")[0] == verify.BAD
        assert check("/h264/orig.mp4", "/mute.mp4")[0] == verify.BAD
        assert check("/h264/orig.mp4", "/h264.mp4")[0] == verify.BAD
        assert check("/h264/orig.mp4", "/junk.mp4")[0] == verify.INCONCLUSIVE

    def test_wav_and_its_mp3(self, tmp_path, cdn):
        for name, sec in (("a.wav", 20), ("a.mp3", 20), ("cut.mp3", 12)):
            subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i",
                            f"sine=duration={sec}", str(tmp_path / name)], check=True)
        check = verify.make_successor_check(cdn, "ffprobe")
        assert check("/wav/a.wav", "/a.mp3")[0] == verify.OK
        assert check("/wav/a.wav", "/cut.mp3")[0] == verify.BAD


class TestDeleteOnlyWhatPassed:
    def _run(self, monkeypatch, verdicts):
        """Run the scheduled delete synchronously; returns deleted paths."""
        names = list(verdicts)
        dbx = MagicMock()
        dbx.list_folder.side_effect = lambda p, recursive=False: [
            SimpleNamespace(name=n, size=5) for n in names]
        dbx.read_text_file.return_value = ""
        monkeypatch.setattr(reorganize.time, "sleep", lambda s: None)
        monkeypatch.setattr(
            reorganize.threading, "Thread",
            lambda target, **k: SimpleNamespace(start=target))
        reorganize.KEPT_ORIGINALS.clear()
        calls = {n: iter(v) for n, v in verdicts.items()}
        reorganize.schedule_h264_delete(
            dbx, "/A/h264", 300, successor_resolver=lambda n: n,
            successor_check=lambda b, s: (next(calls[Path(b).name]), "why"))
        return [c.args[0] for c in dbx.delete_file.call_args_list], dbx

    def test_bad_and_unknown_are_kept(self, monkeypatch):
        deleted, dbx = self._run(monkeypatch, {
            "ok.mp4": ["ok"], "bad.mp4": ["bad"],
            "flaky.mp4": ["inconclusive", "ok"],
            "never.mp4": ["inconclusive"] * 3,
        })
        assert sorted(deleted) == ["/A/h264/flaky.mp4", "/A/h264/ok.mp4"]
        assert {p for p, _ in reorganize.KEPT_ORIGINALS} == {
            "/A/h264/bad.mp4", "/A/h264/never.mp4"}
        # The audit log must list only what was really deleted.
        log = dbx.write_text_file.call_args.args[1]
        assert "ok.mp4" in log and "bad.mp4" not in log

    def test_every_caller_passes_the_check(self):
        src = Path(reorganize.__file__).parent
        for f in ("workers.py", "cold_sweep.py", "api.py"):
            text = (src / f).read_text(encoding="utf-8")
            calls = re.findall(r"^\s+schedule_h264_delete\((?!\s*$\n\s*\))", text, re.M)
            assert text.count("successor_check=") == len(calls) > 0, f


# ---------------------------------------------------------------- failures


class TestAudioRetry:
    def _worker(self, tmp_path, retries):
        db = Database(tmp_path / "t.db")
        db.initialize()
        w = _worker(AudioTranscoder, "audio-0")
        w.db = db
        w.config.watchdog.max_retries = retries
        w.disk_budget = MagicMock()
        job = db.create_job("/A/x.wav", "r", 10, "o", kind="audio")
        return w, db, job

    def test_retries_until_the_limit(self, tmp_path):
        w, db, job = self._worker(tmp_path, 3)
        states = []
        for _ in range(3):
            w._handle_failure(job, "boom")
            states.append(db.get_job(job.id).state)
        assert states == [JobState.RETRY_WAIT, JobState.RETRY_WAIT, JobState.FAILED]
        w.disk_budget.release.assert_called_once_with(job.id)

    def test_old_unretried_failures_come_back_once(self, tmp_path):
        w, db, job = self._worker(tmp_path, 3)
        db.increment_retry(job.id, 3)
        db.update_job_state(job.id, JobState.FAILED, error_message="boom")
        video = db.create_job("/A/v.mp4", "r", 10, "o")
        db.update_job_state(video.id, JobState.FAILED)
        assert db.requeue_unretried_audio(3) == 1
        assert db.get_job(job.id).state == JobState.RETRY_WAIT
        assert db.get_job(video.id).state == JobState.FAILED
        # Exhausted for real this time: not revived again.
        for _ in range(2):
            w._handle_failure(job, "boom")
        assert db.get_job(job.id).state == JobState.FAILED
        assert db.requeue_unretried_audio(3) == 0


@needs_ffmpeg
class TestFFmpegThatNeverStarts:
    """The three "near-empty ISO" incidents: ffmpeg died without printing a
    line in three workers within 60 ms. Not the files' fault."""

    def _run(self, tmp_path, script):
        from transcoder.config import Config
        from transcoder.encoder_detect import EncoderType

        exe = tmp_path / "fake_ffmpeg.sh"
        exe.write_text(f"#!/bin/sh\necho run >> {tmp_path}/runs\n{script}\n")
        exe.chmod(0o755)
        cfg = Config(dropbox_token="x", local_staging_dir=tmp_path / "s",
                     log_dir=tmp_path / "log", database_path=tmp_path / "t.db",
                     ffmpeg_path=str(exe))
        db = Database(cfg.database_path)
        db.initialize()
        d = tmp_path / "s" / "job_1"
        d.mkdir(parents=True)
        src = _make(d / "input.mp4", 2)
        job = db.create_job("/Podfactory/a.mp4", "r", src.stat().st_size, "o")
        db.update_job_state(job.id, JobState.DOWNLOADED, local_input_path=str(src))
        disp = MagicMock()
        disp.is_paused.return_value = False
        reporter = MagicMock()
        w = TranscodeWorker(0, cfg, db, threading.Event(), disp,
                            encoder=EncoderType.QSV, incident_reporter=reporter)
        w.process_job(db.get_job(job.id))
        runs = (tmp_path / "runs").read_text().count("run")
        return db.get_job(job.id), reporter, runs

    @pytest.mark.skipif(sys.platform == "win32", reason="shell script stub")
    def test_silent_death_is_retried_without_cpu_or_incident(self, tmp_path):
        job, reporter, runs = self._run(tmp_path, "exit 1")
        assert job.state == JobState.RETRY_WAIT and "could not start" in job.error_message
        assert job.encoder_used == "hevc_qsv" and runs == 1
        reporter.report.assert_not_called()

    @pytest.mark.skipif(sys.platform == "win32", reason="shell script stub")
    def test_a_real_encoder_error_still_falls_back_to_cpu(self, tmp_path):
        job, reporter, runs = self._run(tmp_path, "echo 'Error opening encoder'; exit 1")
        assert job.encoder_used == "libx265" and runs == 4
        reporter.report.assert_called_once()
