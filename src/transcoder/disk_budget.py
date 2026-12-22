"""
Staging-disk budget for the download pipeline.

When the daemon points at a 200TB Dropbox but has only a few TB of local disk,
uncontrolled parallel downloads fill the staging directory in minutes and
every worker starts failing with ENOSPC. The DiskBudget class hands out
reservations: a download worker must acquire one before it fetches, and
releases it once the job has been uploaded and the staging files deleted.

Disabled by default; flip `config.disk_budget.enabled` to turn it on.
"""

from __future__ import annotations

import logging
import shutil
import threading
import time
from pathlib import Path
from typing import Callable

from .database import Database

logger = logging.getLogger(__name__)


class DiskBudget:
    """Thread-safe admission control over `local_staging_dir`."""

    def __init__(
        self,
        staging_dir: Path,
        db: Database,
        max_staging_bytes: int,
        min_free_bytes: int,
        poll_interval_sec: int = 30,
        enabled: bool = True,
    ) -> None:
        self.staging_dir = Path(staging_dir)
        self.db = db
        self.max_staging_bytes = int(max_staging_bytes)
        self.min_free_bytes = int(min_free_bytes)
        self.poll_interval_sec = max(1, int(poll_interval_sec))
        self.enabled = bool(enabled)
        # One Python-level lock in front of the SQL read+write; SQLite's own
        # transactions would also work but the lock makes the admit-then-reserve
        # sequence atomic across multiple threads in this process.
        self._lock = threading.Lock()
        # Granted downloads: job_id -> (bytes granted, bytes its folder held
        # at that moment). See _still_to_write.
        self._granted: dict[int, tuple[int, int]] = {}
        # Jobs waiting for space right now: job_id -> (bytes needed, floor).
        self._waiting: dict[int, tuple[int, int]] = {}
        # Start of the current run of denials (time.time()); any grant ends it.
        self._barred_since: float | None = None
        self._last_denied_at: float = 0.0
        self._last_reason: str = ""

    # A run of denials survives short gaps (a worker swapping one waiting job
    # for another), but not a real break such as a long pause.
    _BARRED_GAP_SEC = 300.0

    def barred(self) -> dict | None:
        """Why downloads are being refused right now, or None if they aren't.

        {since, jobs, free_bytes, min_free_bytes, short_bytes, reason}: what
        the dashboard, self-health and telemetry show (v8.6.0). Before that the
        only trace of a five-day stop was one INFO line in the log.
        """
        with self._lock:
            if not self._waiting or self._barred_since is None:
                return None
            needed, floor = min(self._waiting.values(), key=lambda w: w[0] + w[1])
            out = {
                "since": self._barred_since,
                "jobs": len(self._waiting),
                "reason": self._last_reason,
            }
        free = self._free_on_staging()
        out["free_bytes"] = free
        out["min_free_bytes"] = floor
        # How much must be freed before the easiest waiting job can start.
        out["short_bytes"] = max(0, floor + needed + self._still_to_write() - free)
        return out

    def _note_denied(self, job_id: int, size_bytes: int, floor: int, reason: str) -> None:
        now = time.time()
        with self._lock:
            if self._barred_since is None or now - self._last_denied_at > self._BARRED_GAP_SEC:
                self._barred_since = now
            self._last_denied_at = now
            self._last_reason = reason
            self._waiting[job_id] = (size_bytes, floor)

    # --------------------------------------------------------------- admission

    def _free_on_staging(self) -> int:
        try:
            return shutil.disk_usage(self.staging_dir).free
        except (FileNotFoundError, OSError):
            # Staging dir may not exist yet at startup; treat as abundant.
            return max(self.max_staging_bytes, self.min_free_bytes) * 2

    def _on_disk(self, job_id: int) -> int:
        """Bytes in this job's staging folder."""
        total = 0
        try:
            for f in (self.staging_dir / f"job_{job_id}").iterdir():
                total += f.stat().st_size
        except OSError:
            pass
        return total

    def _still_to_write(self) -> int:
        """Bytes already granted to other downloads but not on disk yet.

        Free space doesn't show them. Without this, four 100 GB downloads
        starting together each saw the same free space and all got in, going
        300 GB below the reserve.
        """
        total = 0
        for job_id, (granted, start) in list(self._granted.items()):
            left = granted - max(0, self._on_disk(job_id) - start)
            if left > 0:
                total += left
            else:
                self._granted.pop(job_id, None)
        return total

    def _floor(self, min_free_scale: float) -> int:
        return int(self.min_free_bytes * max(0.0, min(1.0, min_free_scale)))

    def can_admit(
        self, size_bytes: int, min_free_scale: float = 1.0,
    ) -> tuple[bool, str | None]:
        """
        Check whether `size_bytes` can be safely reserved right now.

        Returns (True, None) when admission is allowed, or (False, reason)
        when the caller must wait.
        """
        if not self.enabled:
            return True, None
        if size_bytes <= 0:
            # Everything is on disk already; refusing would only keep the job
            # from finishing and freeing its space.
            return True, None
        min_free = self._floor(min_free_scale)
        reserved = self.db.total_reserved_bytes()
        if reserved + size_bytes > self.max_staging_bytes:
            return False, (
                f"staging budget exhausted: reserved={reserved}B, "
                f"incoming={size_bytes}B, cap={self.max_staging_bytes}B"
            )
        free_after = self._free_on_staging() - self._still_to_write() - size_bytes
        if free_after < min_free:
            return False, (
                f"insufficient free space: after={free_after}B < "
                f"min_free={min_free}B"
            )
        return True, None

    def try_reserve(
        self, job_id: int, size_bytes: int, min_free_scale: float = 1.0,
    ) -> tuple[bool, str | None]:
        """Atomic admit + reserve. Returns (granted, reason_if_denied)."""
        if not self.enabled:
            return True, None
        with self._lock:
            ok, reason = self.can_admit(size_bytes, min_free_scale)
            if not ok:
                return False, reason
            self.db.reserve_disk(job_id, size_bytes)
            if size_bytes > 0:
                self._granted[job_id] = (size_bytes, self._on_disk(job_id))
            return True, None

    def release(self, job_id: int) -> None:
        self._granted.pop(job_id, None)
        if not self.enabled:
            return
        try:
            self.db.release_disk(job_id)
        except Exception:
            logger.exception("release_disk(%s) failed", job_id)

    def wait_for_slot(
        self,
        job_id: int,
        size_bytes: int,
        stop_event: threading.Event,
        interrupt: Callable[[], None] | None = None,
        min_free_scale: float = 1.0,
    ) -> bool:
        """
        Block until `size_bytes` can be reserved for this job_id.

        Logs the first stall and then every 5 minutes while the stall lasts,
        to keep operator logs readable for a daemon that might wait hours
        for staging to drain.

        `interrupt` is called about once a second while waiting and may raise
        to give the slot up (pause, a fast-lane file waiting); the exception
        reaches the caller. `min_free_scale` lowers the free-space floor for
        this job (fast lane).

        Returns True when the reservation was granted, or False if stop_event
        was signalled while waiting.
        """
        if not self.enabled:
            return True

        first_stall = True
        last_log = 0.0

        try:
            while not stop_event.is_set():
                granted, reason = self.try_reserve(job_id, size_bytes, min_free_scale)
                if granted:
                    with self._lock:
                        self._waiting.pop(job_id, None)
                        # A fast-lane file let in under its lower floor says
                        # nothing about the backlog still waiting outside.
                        if size_bytes > 0 and (min_free_scale >= 1.0 or not self._waiting):
                            self._barred_since = None
                    if not first_stall:
                        logger.info(
                            "disk_budget: admitted job %s (%.2f GB) after waiting",
                            job_id,
                            size_bytes / (1024 ** 3),
                        )
                    return True

                self._note_denied(
                    job_id, size_bytes, self._floor(min_free_scale), reason or "",
                )
                now = time.monotonic()
                if first_stall or (now - last_log) > 300.0:
                    logger.info(
                        "disk_budget: job %s (%.2f GB) stalled — %s",
                        job_id,
                        size_bytes / (1024 ** 3),
                        reason,
                    )
                    last_log = now
                    first_stall = False

                next_check = now + self.poll_interval_sec
                while time.monotonic() < next_check:
                    if interrupt is not None:
                        interrupt()
                    if stop_event.wait(min(1.0, self.poll_interval_sec)):
                        return False

            return False
        finally:
            with self._lock:
                self._waiting.pop(job_id, None)
