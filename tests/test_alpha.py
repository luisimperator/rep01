"""Transparent .mov files are never converted nor replaced (v8.6.2)."""
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from tests.test_integrity import _make, cdn, needs_ffmpeg  # noqa: E402,F401
from tests.test_log_study import ROOT, _f, _stage, rig  # noqa: E402,F401

from transcoder import reorganize, verify  # noqa: E402
from transcoder.cold_sweep import run_cold_sweep  # noqa: E402
from transcoder.database import JobState  # noqa: E402
from transcoder.dispatcher import JobDispatcher  # noqa: E402
from transcoder.utils import path_is_alpha_mov, pix_fmt_has_alpha  # noqa: E402
from transcoder.workers import DownloadWorker, TranscodeWorker  # noqa: E402

EP = f"{ROOT}/Podfactory3/Pós HeavyDrops/2026-12-18 slot2 g1 - Escola de CEOs/video"


@pytest.fixture(autouse=True)
def _no_proxy(monkeypatch):
    for k in ("http_proxy", "HTTP_PROXY"):
        monkeypatch.delenv(k, raising=False)


@pytest.mark.parametrize("path,alpha", [
    (f"{EP}/Cam alpha/cam 3.mov", True),
    (f"{EP}/Cam alpha/CEOS_CAM1.mov", True),
    (f"{EP}/CAM ALPHA/x.MOV", True),
    ("/A/render/logo_alpha.mov", True),
    (f"{EP}/Cam alpha/cam 3.mp4", False),            # mp4 can't carry it here
    (f"{EP}/Video ISO Files/cam 3.mov", False),
    ("/Alpha Capital/2026/video/A001.mov", False),   # a client's name
    ("/A/alphabet/x.mov", False),
])
def test_path_rule(path, alpha):
    assert path_is_alpha_mov(path) is alpha


def test_pixel_formats():
    assert all(map(pix_fmt_has_alpha, ("yuva444p10le", "yuva444p12le", "argb", "rgba64le", "gbrap12le")))
    assert not any(map(pix_fmt_has_alpha, ("yuv420p", "yuv422p10le", "yuv444p10le", "rgb24", "gbrp", None)))


def _mov(path, pix="yuva444p10le"):
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-i",
                    "testsrc=size=160x90:rate=30:duration=1", "-pix_fmt", pix,
                    "-c:v", "prores_ks", "-profile:v", "4444", str(path)], check=True)
    return path


@needs_ffmpeg
class TestRealFiles:
    def test_remote_answer(self, tmp_path, cdn):  # noqa: F811
        _mov(tmp_path / "keyed.mov")
        _mov(tmp_path / "opaque.mov", "yuv444p10le")
        ask = lambda n: verify.remote_has_alpha(cdn, "ffprobe", f"/A/{n}")  # noqa: E731
        assert ask("keyed.mov") is True
        assert ask("opaque.mov") is False
        assert ask("missing.mov") is None

    def _download(self, rig, path):  # noqa: F811
        job = rig.db.create_job(path, "r1", 10 ** 9, "o")
        d = _stage(rig, job.id, "input.mov.partial")
        w = DownloadWorker(0, rig.cfg, rig.db, rig.dbx, MagicMock(), threading.Event(),
                           JobDispatcher(rig.cfg, rig.db, threading.Event()))
        w._download_job = MagicMock()
        w.process_job(job)
        return rig.db.get_job(job.id).state, w._download_job.called, d.exists()

    def test_never_downloaded(self, rig, tmp_path, cdn):  # noqa: F811
        """By folder, or by opening it; the leftovers of a half download go."""
        _mov(tmp_path / "keyed.mov")
        _mov(tmp_path / "opaque.mov", "yuv444p10le")
        rig.dbx.get_temporary_link.side_effect = cdn.get_temporary_link.side_effect
        assert self._download(rig, f"{EP}/Cam alpha/cam 3.mov") == (
            JobState.SKIPPED_EXCLUDED, False, False)
        assert self._download(rig, f"{EP}/graphics/keyed.mov") == (
            JobState.SKIPPED_EXCLUDED, False, False)
        assert self._download(rig, f"{EP}/graphics/opaque.mov")[1] is True

    def test_already_downloaded_one_is_not_encoded(self, rig):  # noqa: F811
        job = rig.db.create_job(f"{EP}/graphics/keyed.mov", "r1", 100, "o")
        d = rig.cfg.local_staging_dir / f"job_{job.id}"
        d.mkdir(parents=True)
        rig.db.update_job_state(job.id, JobState.DOWNLOADED,
                                local_input_path=str(_mov(d / "input.mov")))
        w = TranscodeWorker(0, rig.cfg, rig.db, threading.Event(), MagicMock())
        w._run_ffmpeg = MagicMock()
        w.process_job(rig.db.get_job(job.id))
        assert rig.db.get_job(job.id).state == JobState.SKIPPED_EXCLUDED
        assert not w._run_ffmpeg.called and not d.exists()

    def test_backup_with_alpha_is_never_deleted(self, tmp_path, cdn):  # noqa: F811
        _mov(tmp_path / "keyed.mov")
        _make(tmp_path / "flat.mov", 1, "libx265", audio=False)
        check = verify.make_successor_check(cdn, "ffprobe")
        assert check("/A/h264/keyed.mov", "/A/flat.mov")[0] == verify.BAD


class TestSwap:
    def _pair(self, rig, folder, name):  # noqa: F811
        rig.files[f"{folder}/{name}"] = _f(f"{folder}/{name}", age_h=5000)
        rig.files[f"{folder}/h265/{name}"] = _f(f"{folder}/h265/{name}", age_h=4000)

    def test_cold_sweep_swaps_the_others_and_leaves_these(self, rig, monkeypatch):  # noqa: F811
        p = f"{ROOT}/Cold/video"
        answers = {"keyed.mov": True, "opaque.mov": False, "unsure.mov": None}
        for n in (*answers, "cam.mp4"):
            self._pair(rig, p, n)
        self._pair(rig, f"{p}/Cam alpha", "cam 3.mov")
        monkeypatch.setattr(verify, "remote_has_alpha", lambda d, f, path: (
            True if path_is_alpha_mov(path) else answers[path.rsplit("/", 1)[1]]))
        deletes = []
        monkeypatch.setattr("transcoder.cold_sweep.schedule_h264_delete",
                            lambda dbx, d, *a, **k: deletes.append(d))
        res = run_cold_sweep(rig.cfg, rig.db, rig.dbx)
        moved = {c.args[0] for c in rig.dbx.move_file.call_args_list}
        assert res.swapped_pairs == 2 and res.failed_pairs == 0
        assert moved == {f"{p}/{x}" for x in
                         ("cam.mp4", "h265/cam.mp4", "opaque.mov", "h265/opaque.mov")}
        # The transparent neighbour doesn't hold back the folder's cleanup.
        assert deletes == [f"{p}/h264"]

    def test_last_resort_inside_the_swap(self):
        dbx = MagicMock()
        with pytest.raises(ValueError, match="transparency"):
            reorganize.reorganize_pair(dbx, f"{EP}/Cam alpha", "cam 3.mov", 1, 1)
        dbx.move_file.assert_not_called()

    def test_every_caller_filters(self):
        src = Path(reorganize.__file__).parent
        for f in ("workers.py", "cold_sweep.py", "api.py", "main.py"):
            text = (src / f).read_text(encoding="utf-8")
            assert "reorganize_pair(" in text and "without_alpha(" in text, f


def test_scanner_does_not_queue_them(rig):  # noqa: F811
    r = rig.scan._process_file(_f(f"{EP}/Cam alpha/cam 3.mov", age_h=900), False,
                               rig.cfg.stability_profiles.bulk)
    assert r == "skipped_excluded" and rig.db.get_job_by_path(f"{EP}/Cam alpha/cam 3.mov") is None


def test_history_counts(rig):  # noqa: F811
    def done(path, out, codec):
        j = rig.db.create_job(path, "r", 1, out)
        rig.db.update_job_state(j.id, JobState.DONE, output_path=out, input_codec=codec)
    done("/A/Cam alpha/1.mov", "/A/Cam alpha/h265/1.mov", "prores")
    done("/A/Cam alpha/2.mov", "/A/Cam alpha/2.mov", "prores")
    done("/A/v/3.mov", "/A/v/3.mov", "prores")
    done("/Alpha Co/v/4.mov", "/Alpha Co/v/4.mov", "h264")
    done("/A/v/5.mp4", "/A/v/5.mp4", "h264")
    assert rig.db.alpha_history() == {
        "alpha converted": 2, "alpha swapped": 1,
        "other master .mov converted": 1, "other master .mov swapped": 1}
