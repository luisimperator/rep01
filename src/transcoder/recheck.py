"""
Second look at videos once marked "unreadable".

Until v8.6.1 ffprobe ran with its messages turned off, so every failure was
filed as SKIPPED_CORRUPT without a reason: a broken recording, a hiccup of the
machine and a file still being uploaded all looked the same (1990 on HEAVY7).
This opens each of them once more straight on Dropbox, reading only the header
(a few MB), and either sends it back in line, or writes down what is wrong.

Runs in the background, one file at a time, and stops while the daemon is
paused, downloads-only pause included. Only verdicts older than the first run
are looked at: a file that comes back, is downloaded whole and fails again has
had its second chance.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import subprocess
import threading
import time
from typing import TYPE_CHECKING

from .database import JobState
from .utils import SUBPROCESS_FLAGS, is_image_codec

if TYPE_CHECKING:
    from .config import Config
    from .database import Database
    from .dispatcher import JobDispatcher
    from .dropbox_client import DropboxClient

logger = logging.getLogger(__name__)

_HEVC = {"hevc", "h265", "hev1", "hvc1"}
# Starts every verdict written here; rows that have it are not opened again.
MARK = "Rechecked: "

# ffprobe messages that are about the file, and how we count them. Anything
# else (network, timeouts) is no verdict and leaves the row for the next run.
_VERDICTS = (
    ("moov atom not found", "recording never finished (no index)"),
    ("invalid data found", "not a readable video"),
)
_NETWORK = ("http error", "server returned", "connection", "timed out", "i/o error",
            "input/output error", "tls", "network", "failed to resolve", "tcp",
            "ends prematurely")


def judge(returncode: int, stdout: str, stderr: str) -> tuple[str, str]:
    """('ok', codec) | ('bad', reason) | ('unknown', why) from an ffprobe run."""
    if returncode == 0:
        try:
            streams = json.loads(stdout or "{}").get("streams", [])
        except json.JSONDecodeError:
            return "unknown", "unreadable ffprobe output"
        for s in streams:
            if s.get("codec_type") == "video":
                return "ok", (s.get("codec_name") or "unknown").lower()
        return "bad", "no video track"
    text = (stderr or "").lower()
    if any(w in text for w in _NETWORK):
        return "unknown", "network"
    for needle, reason in _VERDICTS:
        if needle in text:
            return "bad", reason
    return "unknown", "ffprobe gave no reason"


class CorruptRecheck(threading.Thread):
    START_DELAY_SEC = 180       # let the daemon settle first
    BETWEEN_FILES_SEC = 0.5
    NEXT_PASS_SEC = 24 * 3600   # what a pass couldn't judge is tried a day later
    MAX_PASSES = 5
    _CUTOFF = "corrupt_recheck.cutoff"
    _TALLY = "corrupt_recheck.tally"

    def __init__(
        self,
        config: "Config",
        db: "Database",
        dropbox: "DropboxClient",
        stop_event: threading.Event,
        dispatcher: "JobDispatcher | None" = None,
    ) -> None:
        super().__init__(name="corrupt-recheck", daemon=True)
        self.config = config
        self.db = db
        self.dropbox = dropbox
        self.stop_event = stop_event
        self.dispatcher = dispatcher

    def run(self) -> None:
        if self.stop_event.wait(self.START_DELAY_SEC):
            return
        for _ in range(self.MAX_PASSES):
            try:
                if self.run_pass() == 0:
                    return
            except Exception:
                logger.exception("recheck: pass failed")
            if self.stop_event.wait(self.NEXT_PASS_SEC):
                return

    # ------------------------------------------------------------------ pass

    def tally(self) -> dict[str, int]:
        """What has been found so far, across restarts: {outcome: count}."""
        try:
            return json.loads(self.db.get_setting(self._TALLY) or "{}")
        except (json.JSONDecodeError, TypeError):
            return {}

    def _count(self, outcome: str) -> None:
        t = self.tally()
        t[outcome] = t.get(outcome, 0) + 1
        self.db.set_setting(self._TALLY, json.dumps(t))

    def run_pass(self) -> int:
        """Go once through what is left; returns how many are still unjudged."""
        cutoff = self.db.get_setting(self._CUTOFF)
        if not cutoff:
            cutoff = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
            self.db.set_setting(self._CUTOFF, cutoff)
        ids = self.db.unexplained_corrupt_jobs(cutoff, MARK)
        if not ids:
            return 0
        logger.info(f"recheck: opening {len(ids)} video(s) once marked unreadable")
        left = failures = 0
        for i, job_id in enumerate(ids):
            if self._wait_turn():
                return len(ids) - i + left
            verdict = self._recheck(job_id)
            if verdict == "unknown":
                left += 1
                failures += 1
                if failures >= 20:
                    logger.warning("recheck: 20 in a row without an answer; trying again later")
                    return len(ids) - i - 1 + left
            else:
                failures = 0
        logger.info(f"recheck: done, {left} without an answer. Totals: {self.tally()}")
        return left

    def _wait_turn(self) -> bool:
        """Pace between files and hold while paused. True = shutting down."""
        if self.stop_event.wait(self.BETWEEN_FILES_SEC):
            return True
        while self.dispatcher is not None and (
            # Opening a header is a (small) Dropbox download too.
            self.dispatcher.is_paused() or self.dispatcher.is_download_paused()
        ):
            if self.stop_event.wait(5):
                return True
        return False

    def _recheck(self, job_id: int) -> str:
        job = self.db.get_job(job_id)
        if job is None or job.state != JobState.SKIPPED_CORRUPT:
            return "skipped"        # someone else dealt with it meanwhile
        path = job.dropbox_path
        try:
            info = self.dropbox.get_metadata(path)
            if info is None:
                self.db.update_job_state(
                    job_id, JobState.SKIPPED_NOT_FOUND, error_message=MARK + "gone from Dropbox",
                )
                self._count("gone from Dropbox")
                return "gone"
            if info.name.startswith("._"):
                verdict, detail = "bad", "macOS sidecar, not a video"
            elif not info.size:
                verdict, detail = "bad", "empty file"
            else:
                verdict, detail = self._probe(path)
        except Exception as e:
            logger.debug(f"recheck: job {job_id}: {type(e).__name__}")
            return "unknown"

        if verdict == "bad":
            self.db.update_job_state(
                job_id, JobState.SKIPPED_CORRUPT, error_message=MARK + detail,
            )
            self._count(detail)
        elif verdict == "ok" and detail in _HEVC:
            self.db.update_job_state(
                job_id, JobState.SKIPPED_HEVC, error_message=MARK + "already H.265",
                input_codec=detail,
            )
            self._count("fine, already H.265")
        elif verdict == "ok" and is_image_codec(detail):
            self.db.update_job_state(
                job_id, JobState.SKIPPED_EXCLUDED, error_message=MARK + f"image codec {detail}",
            )
            self._count("image in a video container")
        elif verdict == "ok":
            try:
                back = self.db.requeue_revision(
                    job_id, info.rev, info.size, info.client_modified or info.server_modified,
                )
            except sqlite3.IntegrityError:
                return "skipped"    # another job for this path is already active
            if back:
                logger.info(f"recheck: readable after all, back in line: {path}")
                self._count("fine, back in line")
        return verdict

    def _probe(self, path: str) -> tuple[str, str]:
        url = self.dropbox.get_temporary_link(path)
        if not url:
            return "unknown", "no link"
        try:
            r = subprocess.run(
                [self.config.ffprobe_path, "-v", "error", "-print_format", "json",
                 "-show_streams", "-i", url],
                capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=120, **SUBPROCESS_FLAGS,
            )
        except (subprocess.TimeoutExpired, OSError):
            return "unknown", "ffprobe did not finish"
        # The link opens the file for anyone: keep it out of what we inspect,
        # store and log.
        return judge(r.returncode, r.stdout, (r.stderr or "").replace(url, "<file>"))
