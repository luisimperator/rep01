"""Boot the whole daemon against a fake Dropbox and push one video through.

HEAVY7 updates itself: a wiring mistake that only shows at startup would take
the machine down with nobody there.
"""
import json
import shutil
import sys
import threading
import time
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from tests.test_integrity import _hash, _make  # noqa: E402

from transcoder import main as main_mod  # noqa: E402
from transcoder.config import Config  # noqa: E402
from transcoder.database import JobState  # noqa: E402
from transcoder.dropbox_client import DropboxClient, DropboxFileInfo  # noqa: E402

ROOT = "/HeavyDrops"


class FakeDropbox(DropboxClient):
    namespace = "fake"

    def __init__(self, files):
        self.files = dict(files)
        self.downloads = []

    def _info(self, path):
        when = datetime.now() - timedelta(days=400)
        return DropboxFileInfo(
            path=path, name=path.rsplit("/", 1)[1], size=len(self.files[path]),
            rev="r1", server_modified=when, client_modified=when,
            content_hash=_hash(self.files[path]))

    def check_connection(self):
        return True

    def get_space_usage(self):
        return {"used": 1, "allocated": 2}

    def get_metadata(self, path):
        return self._info(path) if path in self.files else None

    def list_folder_entries(self, path, recursive=False):
        for p in list(self.files):
            parent = p.rsplit("/", 1)[0]
            if parent == path or (recursive and p.startswith(path + "/")):
                yield self._info(p)
        yield "cursor"

    def list_folder_delta(self, *a, **k):
        return iter(())

    def create_folder(self, path):
        return True

    def file_exists(self, path):
        return path in self.files

    def move_file(self, src, dst, allow_overwrite=False):
        self.files[dst] = self.files.pop(src)
        return True

    def read_text_file(self, path, encoding="utf-8"):
        return self.files[path].decode(encoding) if path in self.files else None

    def write_text_file(self, path, content, encoding="utf-8"):
        self.files[path] = content.encode(encoding)
        return True

    def download_file_with_rev_check(self, path, local, progress_callback=None, **k):
        self.downloads.append(path)
        local.write_bytes(self.files[path])
        if progress_callback:
            progress_callback(len(self.files[path]), len(self.files[path]))

    def upload_file(self, local, path, overwrite=False, progress_callback=None):
        self.files[path] = Path(local).read_bytes()
        return self._info(path)


def _free_port():
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.skipif(not (shutil.which("ffmpeg") and shutil.which("ffprobe")),
                    reason="ffmpeg missing")
def test_daemon_boots_converts_and_answers(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GITHUB_TOKEN", "")
    src = _make(tmp_path / "src.mp4", 1.5)
    video = f"{ROOT}/Podfactory/ep1/cam.mp4"
    dbx = FakeDropbox({video: src.read_bytes()})
    monkeypatch.setattr(main_mod, "make_client_from_config", lambda *a, **k: dbx)
    monkeypatch.setattr("transcoder.api._kill_all_ffmpeg", lambda: 0)
    port = _free_port()
    cfg = Config(
        dropbox_token="x", dropbox_root=ROOT, local_staging_dir=tmp_path / "staging",
        local_output_dir=tmp_path / "out", log_dir=tmp_path / "log",
        database_path=tmp_path / "t.db", lockfile_path=tmp_path / "lock",
        encoder_preference="cpu", api={"port": port}, updater={"enabled": False},
        disk_budget={"enabled": True, "min_free_bytes": 1 << 30},
        dispatcher={"poll_interval_sec": 0.5}, low_bitrate_skip_mbps_per_megapixel=0,
        # Never due while the test runs.
        cold_sweep={"daily_run_at": (datetime.now() + timedelta(hours=2)).strftime("%H:%M")},
    )
    d = main_mod.Daemon(cfg)
    d.setup()
    try:
        d.db.create_job(video, "r1", len(dbx.files[video]),
                        f"{ROOT}/Podfactory/ep1/h265/cam.mp4")
        # A file downloaded before the restart, which only a full disk stands
        # in front of: it must reach the encoder without a new download.
        for i in range(40):
            d.db.create_job(f"{ROOT}/Queue/{i}.mp4", "r1", 10 ** 9, "o")
        left = f"{ROOT}/Backlog/old.mp4"
        dbx.files[left] = dbx.files[video]
        behind = d.db.create_job(left, "r1", len(dbx.files[left]), f"{ROOT}/Backlog/h265/old.mp4")
        staged = tmp_path / "staging" / f"job_{behind.id}"
        staged.mkdir(parents=True)
        (staged / "input.mp4").write_bytes(dbx.files[left])
        d.disk_budget.min_free_bytes = 1 << 60
        d.config.disk_budget.priority_min_free_fraction = 0.0
        d.start_workers()
        end = time.monotonic() + 40
        job = None
        while time.monotonic() < end:
            job = d.db.get_job_by_path(video)
            if job.state == d.db.get_job(behind.id).state == JobState.DONE:
                break
            time.sleep(0.2)
        assert job.state == JobState.DONE, (job.state, job.error_message)
        assert f"{ROOT}/Podfactory/ep1/h265/cam.mp4" in dbx.files
        assert d.db.get_job(behind.id).state == JobState.DONE
        assert left not in dbx.downloads and video in dbx.downloads
        # Backlog, cold for over a year: swapped, with the original backed up.
        end = time.monotonic() + 10
        while f"{ROOT}/Backlog/h264/old.mp4" not in dbx.files and time.monotonic() < end:
            time.sleep(0.1)
        assert dbx.files[f"{ROOT}/Backlog/h264/old.mp4"] == src.read_bytes()
        assert dbx.files[left] != src.read_bytes()
        assert video in dbx.files          # fast lane: the original stays put

        assert d.stall_monitor.check() is None
        assert d.self_health.run_once()["escalations"] == 0
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        for route in ("status", "stats", "lighthouse", "projection", "health", "active"):
            with opener.open(f"http://127.0.0.1:{port}/api/{route}", timeout=10) as r:
                assert json.loads(r.read())["ok"] is True, route
        names = {t.name for t in threading.enumerate()}
        assert "self-health" in names and "cold-sweep" in names
        assert "corrupt-recheck" in names
    finally:
        d.stop()
