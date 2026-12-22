"""A video with nothing to convert is found out before the download (v8.7.1).

HEAVY7, 2026-12-22: 77 videos in a row, some 150 GB, were downloaded whole only
to find out they already were H.265. The old check probed 16 MB from each end
of the file, and a video with its index at the end (cameras, iPhones, most
exports) can't be read from a loose piece: in 19 days of log it never worked.

Pinned contract:
  1. ffprobe opens the file through a temporary link, wherever the index is.
  2. The rules are the same ones applied after the download, with the same
     answer, and they come before the wait for disk space.
  3. When the file can't be read from there, it is downloaded as before.
  4. The link, which opens the file for anyone, never reaches the log.
"""
import logging
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from tests.test_integrity import cdn, needs_ffmpeg  # noqa: E402,F401
from tests.test_log_study import ROOT, _stage, rig  # noqa: E402,F401

from transcoder import prober, workers  # noqa: E402
from transcoder.database import JobState  # noqa: E402
from transcoder.disk_budget import DiskBudget  # noqa: E402
from transcoder.dispatcher import JobDispatcher  # noqa: E402
from transcoder.telemetry import StatusPublisher  # noqa: E402
from transcoder.workers import DownloadWorker, TranscodeWorker  # noqa: E402

POD = f"{ROOT}/Podfactory3/ep/video/Video ISO Files"
BIG = 10 ** 9
pytestmark = needs_ffmpeg

H265 = ("-c:v", "libx265", "-x265-params", "log-level=error", "-tag:v", "hvc1")
H264 = ("-c:v", "libx264")
FIRST = ("-movflags", "+faststart")
NOISY = ("-vf", "noise=alls=60:allf=t", "-crf", "15")     # a real camera is never this clean
LOW = ("-b:v", "20k", "-maxrate", "20k", "-bufsize", "40k")


@pytest.fixture(autouse=True)
def _no_proxy(monkeypatch):
    for k in ("http_proxy", "HTTP_PROXY"):
        monkeypatch.delenv(k, raising=False)


def _video(path, *codec, pix="yuv420p", sec=1):
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-i",
                    f"testsrc=size=320x180:rate=30:duration={sec}", "-pix_fmt", pix,
                    *codec, str(path)], check=True)
    return path


@pytest.fixture
def dl(rig, cdn):  # noqa: F811
    """A DownloadWorker over a fake Dropbox that serves real files."""
    rig.dbx.get_temporary_link.side_effect = cdn.get_temporary_link.side_effect
    rig.disp = JobDispatcher(rig.cfg, rig.db, threading.Event())
    rig.budget = DiskBudget(rig.cfg.local_staging_dir, rig.db, 1 << 50, 1 << 20, 1, True)
    w = DownloadWorker(0, rig.cfg, rig.db, rig.dbx, MagicMock(), threading.Event(),
                       rig.disp, disk_budget=rig.budget)
    w._download_job = MagicMock()

    def go(path, size=BIG, partial=True, **kw):
        job = rig.db.create_job(path, "r1", size, "o", **kw)
        d = _stage(rig, job.id, "input.mp4.partial") if partial else None
        w._download_job.reset_mock()
        w.process_job(job)
        return SimpleNamespace(job=rig.db.get_job(job.id), dir=d,
                               downloaded=w._download_job.called)

    go.worker = w
    return go


def _encode_side(rig, src, path):  # noqa: F811
    """What the encode worker decides with the same file already downloaded."""
    job = rig.db.create_job(path, "r2", BIG, "o")
    d = _stage(rig, job.id, "x")
    (d / f"input{src.suffix}").write_bytes(src.read_bytes())
    rig.db.update_job_state(job.id, JobState.DOWNLOADED,
                            local_input_path=str(d / f"input{src.suffix}"))
    w = TranscodeWorker(0, rig.cfg, rig.db, threading.Event(), MagicMock())
    w._run_ffmpeg = MagicMock(side_effect=RuntimeError("would encode"))
    w.process_job(rig.db.get_job(job.id))
    got = rig.db.get_job(job.id)
    return got if not w._run_ffmpeg.called else None


# name, encoder options, what happens
CASES = [
    ("iphone.mov", H265, JobState.SKIPPED_HEVC),
    ("camera.mp4", H265, JobState.SKIPPED_HEVC),
    ("export.mp4", (*H265, *FIRST), JobState.SKIPPED_HEVC),
    ("stream.ts", H265, JobState.SKIPPED_HEVC),
    ("low.mp4", (*H264, *LOW), JobState.SKIPPED_LOW_BITRATE),
    ("low.mov", (*H264, *LOW, *FIRST), JobState.SKIPPED_LOW_BITRATE),
    ("logo.mov", ("-c:v", "png"), JobState.SKIPPED_EXCLUDED),
    ("cam.mp4", (*H264, *NOISY), None),
    ("cam.mov", (*H264, *NOISY, *FIRST), None),
    ("cam.mxf", ("-c:v", "mpeg2video", "-q:v", "2"), None),
]


class TestVerdicts:
    @pytest.mark.parametrize("name,codec,state", CASES, ids=[c[0] for c in CASES])
    def test_same_answer_before_and_after_the_download(self, rig, dl, name, codec, state):  # noqa: F811
        src = _video(rig.tmp / name, *codec, pix="rgb24" if "png" in codec else "yuv420p")
        before = dl(f"{ROOT}/A/{name}")
        rig.db.update_job_state(before.job.id, JobState.DONE)
        after = _encode_side(rig, src, f"{ROOT}/A/{name}")
        if state is None:
            assert before.downloaded and after is None
            return
        assert not before.downloaded
        got = before.job
        assert got.state == after.state == state
        assert got.input_codec == after.input_codec
        assert got.input_bitrate_kbps == after.input_bitrate_kbps
        assert got.error_message.endswith("(seen before downloading)")
        assert "seen before" not in (after.error_message or "")
        # Leftovers of a half download go, and no disk stays reserved.
        assert not before.dir.exists()
        assert rig.db.total_reserved_bytes() == 0

    def test_fast_lane_takes_low_bitrate_but_not_h265(self, rig, dl):  # noqa: F811
        _video(rig.tmp / "cam1.mp4", *H264, *LOW)
        _video(rig.tmp / "cam2.mp4", *H265)
        assert dl(f"{POD}/cam1.mp4").downloaded
        got = dl(f"{POD}/cam2.mp4")
        assert not got.downloaded and got.job.state == JobState.SKIPPED_HEVC

    def test_needs_no_room_on_disk(self, rig, dl, monkeypatch):  # noqa: F811
        """It used to wait behind the disk reserve like a real download."""
        monkeypatch.setattr(rig.budget, "_free_on_staging", lambda: 0)
        _video(rig.tmp / "a.mov", *H265)
        assert dl(f"{ROOT}/A/a.mov").job.state == JobState.SKIPPED_HEVC


class TestCost:
    def test_reads_a_few_mb_of_a_big_file(self, rig, tmp_path):  # noqa: F811
        """40 MB with the index at the end."""
        import http.server
        import re
        f = tmp_path / "big.mov"
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-i",
                        "nullsrc=s=1280x720:r=30:d=2,geq=random(1)*255:128:128",
                        "-pix_fmt", "yuv420p", "-c:v", "mpeg4", "-q:v", "1", "-g", "1",
                        str(f)], check=True)
        data, sent = f.read_bytes(), []
        assert len(data) > 30e6 and data.rfind(b"moov") > len(data) * 0.9

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                a = int(re.match(r"bytes=(\d+)-", self.headers.get("Range") or "bytes=0-")[1])
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {a}-{len(data) - 1}/{len(data)}")
                self.send_header("Content-Length", str(len(data) - a))
                self.end_headers()
                try:
                    for i in range(a, len(data), 65536):
                        self.wfile.write(data[i:i + 65536])
                        sent.append(len(data[i:i + 65536]))
                except OSError:
                    self.close_connection = True

            def log_message(self, *a):
                pass

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            got = prober.probe_video(f"http://127.0.0.1:{srv.server_port}/x")
        finally:
            srv.shutdown()
        assert got.video_info.codec_name == "mpeg4"
        assert sum(sent) < len(data) / 2

    def test_a_resumed_download_is_not_checked_again(self, rig, dl):  # noqa: F811
        _video(rig.tmp / "a.mp4", *H264, *NOISY)
        job = dl(f"{ROOT}/A/a.mp4").job
        assert rig.dbx.get_temporary_link.call_count == 1
        dl.worker.process_job(job)
        assert rig.dbx.get_temporary_link.call_count == 1
        job.dropbox_rev = "r2"                          # a new version is
        dl.worker.process_job(job)
        assert rig.dbx.get_temporary_link.call_count == 2

    @pytest.mark.parametrize("why", ["small", "off", "audio"])
    def test_not_worth_opening(self, rig, dl, why):  # noqa: F811
        if why == "off":
            rig.cfg.preflight_hevc_probe_mb = 0
        _video(rig.tmp / "a.mp4", *H265)
        got = dl(f"{ROOT}/A/a.mp4", size=32 << 20 if why == "small" else BIG,
                 **({"kind": "audio"} if why == "audio" else {}))
        assert got.downloaded and not rig.dbx.get_temporary_link.called

    def test_nor_what_is_already_on_disk(self, rig, dl):  # noqa: F811
        job = rig.db.create_job(f"{ROOT}/A/a.mp4", "r1", 100, "o")
        rig.cfg.preflight_hevc_probe_mb = 1
        _stage(rig, job.id, size=100)
        dl.worker.process_job(job)
        assert rig.db.get_job(job.id).state == JobState.DOWNLOADED
        assert not rig.dbx.get_temporary_link.called


class TestWhenItCannotTell:
    @pytest.mark.parametrize("why", ["broken file", "cdn 404", "no network", "timeout", "killed"])
    def test_downloads_as_before_and_tries_again_next_time(  # noqa: F811
            self, rig, dl, monkeypatch, caplog, why):
        _video(rig.tmp / "a.mp4", *H265)
        secret = "127.0.0.1"
        if why == "broken file":
            (rig.tmp / "a.mp4").write_bytes(b"x" * 5000)
        elif why == "cdn 404":
            (rig.tmp / "a.mp4").unlink()
        elif why == "no network":
            rig.dbx.get_temporary_link.side_effect = ConnectionError("offline")
        else:
            def run(cmd, **k):
                if why == "timeout":
                    raise subprocess.TimeoutExpired(cmd, 60)
                return SimpleNamespace(returncode=1, stdout="", stderr="")
            monkeypatch.setattr(prober.subprocess, "run", run)
        with caplog.at_level(logging.DEBUG):
            got = dl(f"{ROOT}/A/a.mp4")
        assert got.downloaded and got.dir.exists()
        assert got.job.state == JobState.NEW and got.job.retry_count == 0
        assert not rig.disp.checked_before_download
        assert "before the download, downloading it anyway" in caplog.text
        assert secret not in caplog.text

    def test_link_is_hidden_before_the_message_is_cut(self, monkeypatch):
        """The last 300 characters could keep the end of a long link."""
        url = "https://dl.example/" + "k" * 280 + "SECRET"
        monkeypatch.setattr(prober.subprocess, "run", lambda *a, **k: SimpleNamespace(
            returncode=1, stdout="", stderr=f"{url}: moov atom not found"))
        with pytest.raises(prober.ProbeError) as e:
            prober.probe_video(url)
        assert str(e.value) == "ffprobe failed: <file>: moov atom not found"

    def test_gone_from_dropbox(self, rig, dl):  # noqa: F811
        rig.dbx.get_temporary_link.side_effect = lambda p: None
        got = dl(f"{ROOT}/A/a.mp4")
        assert not got.downloaded and got.job.state == JobState.SKIPPED_NOT_FOUND


def test_report_counts_what_was_spared(rig, dl):  # noqa: F811
    _video(rig.tmp / "a.mov", *H265)
    _video(rig.tmp / "b.mp4", *H264, *LOW)
    pub = StatusPublisher(rig.cfg, rig.db, threading.Event(), rig.cfg.log_dir, "tok")
    line = lambda: next(x for x in pub._build_report().splitlines()  # noqa: E731
                        if "seen before downloading" in x)
    assert line().endswith("`0 videos, 0.0 B`")
    dl(f"{ROOT}/Client/a.mov", size=3 << 30)
    dl(f"{ROOT}/Client/b.mp4", size=1 << 30)
    # One judged only after its download doesn't count.
    late = rig.db.create_job(f"{ROOT}/Client/c.mov", "r", 1 << 40, "o")
    rig.db.update_job_state(late.id, JobState.SKIPPED_HEVC)
    assert line().endswith("`2 videos, 4.0 GB`, `already H.265=1`, `low bitrate=1`")
    assert "Client" not in line()


def test_one_set_of_rules():
    src = Path(workers.__file__).read_text(encoding="utf-8")
    assert src.count("JobState.SKIPPED_HEVC") == 1
    assert src.count("JobState.SKIPPED_LOW_BITRATE") == 1
