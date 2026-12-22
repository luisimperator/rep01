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

    def download_file_with_rev_check(self, path, local, progress_callback=None, **k):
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
        dispatcher={"poll_interval_sec": 0.5},
    )
    d = main_mod.Daemon(cfg)
    d.setup()
    try:
        d.db.create_job(video, "r1", len(dbx.files[video]),
                        f"{ROOT}/Podfactory/ep1/h265/cam.mp4")
        d.start_workers()
        end = time.monotonic() + 40
        job = None
        while time.monotonic() < end:
            job = d.db.get_job_by_path(video)
            if job.state == JobState.DONE:
                break
            time.sleep(0.2)
        assert job.state == JobState.DONE, (job.state, job.error_message)
        assert f"{ROOT}/Podfactory/ep1/h265/cam.mp4" in dbx.files
        assert video in dbx.files          # fast lane: the original stays put

        assert d.stall_monitor.check() is None
        assert d.self_health.run_once()["escalations"] == 0
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        for route in ("status", "stats", "lighthouse", "projection", "health", "active"):
            with opener.open(f"http://127.0.0.1:{port}/api/{route}", timeout=10) as r:
                assert json.loads(r.read())["ok"] is True, route
        names = {t.name for t in threading.enumerate()}
        assert "self-health" in names and "cold-sweep" in names
    finally:
        d.stop()
