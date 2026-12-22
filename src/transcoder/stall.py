"""
"Is anything actually moving?": one answer for the dashboard, self-health and
telemetry.

HEAVY7 sat nearly idle from 2026-12-11 to 2026-12-21 (64 videos in ten days,
queue growing by over a thousand) because free disk was hugging the reserve and
every download was refused. Each health report in that period said OK. Nothing
here depends on file names, so the text is safe to publish anywhere.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .database import JobState
from .progress import REGISTRY, ActivityRegistry

if TYPE_CHECKING:
    from .config import Config
    from .database import Database
    from .disk_budget import DiskBudget
    from .dispatcher import JobDispatcher

# Downloads refused this long with nothing else moving either.
BARRED_IDLE_SEC = 15 * 60
# Downloads refused this long, even if something else (the fast lane, a long
# encode) is still running.
BARRED_ANYWAY_SEC = 6 * 3600
# No byte moved and no second encoded for this long, with work waiting.
IDLE_SEC = 2 * 3600

_WORK_STATES = {JobState.NEW, JobState.DOWNLOADED, JobState.UPLOADING}
# What can still move while only downloads are paused.
_STAGED_STATES = {JobState.DOWNLOADED, JobState.UPLOADING}


@dataclass(frozen=True)
class Stall:
    kind: str        # "disk" | "staging" | "idle"; stable, used to group alerts
    since: float     # time.time()
    headline: str
    detail: str


def _gb(n: float) -> str:
    """Decimal GB, the unit of the dashboard's disk settings."""
    return f"{n / 1e9:,.0f} GB"


def _span(sec: float) -> str:
    if sec >= 2 * 86400:
        return f"{sec / 86400:.0f} days"
    if sec >= 2 * 3600:
        return f"{sec / 3600:.0f} hours"
    return f"{max(1, sec / 60):.0f} minutes"


class StallMonitor:
    def __init__(
        self,
        config: "Config",
        db: "Database",
        dispatcher: "JobDispatcher",
        disk_budget: "DiskBudget | None",
        registry: ActivityRegistry = REGISTRY,
    ) -> None:
        self.config = config
        self.db = db
        self.dispatcher = dispatcher
        self.disk_budget = disk_budget
        self.registry = registry
        self._lock = threading.Lock()
        # Being paused isn't being stuck: the idle clock starts over on resume.
        self._not_before = time.time()

    def check(self) -> Stall | None:
        now = time.time()
        if self.dispatcher.is_paused():
            with self._lock:
                self._not_before = now
            return None
        # Downloads paused: files waiting to be downloaded are not a stall. With
        # nothing left to encode or upload the idle clock starts over, so it
        # doesn't go off the moment downloads resume. An encode or upload that
        # stopped moving still counts.
        no_downloads = self.dispatcher.is_download_paused()
        if no_downloads and not self._work_waiting(_STAGED_STATES):
            with self._lock:
                self._not_before = now
            return None
        with self._lock:
            moved_at = max(self.registry.last_progress_at, self._not_before)
        idle = now - moved_at

        barred = (
            self.disk_budget.barred()
            if self.disk_budget is not None and not no_downloads else None
        )
        if barred is not None:
            waited = now - barred["since"]
            if waited >= BARRED_ANYWAY_SEC or (
                waited >= BARRED_IDLE_SEC and idle >= BARRED_IDLE_SEC
            ):
                return self._barred_stall(barred, waited)

        if idle >= IDLE_SEC and self._work_waiting(_WORK_STATES):
            return Stall(
                "idle", moved_at,
                "Stopped: nothing is moving",
                f"There is work in the queue but no download, encode or upload "
                f"has advanced for {_span(idle)}. Restart the daemon; if it "
                f"happens again, the log has the reason.",
            )
        return None

    def _barred_stall(self, barred: dict, waited: float) -> Stall:
        if barred["reason"].startswith("staging budget"):
            return Stall(
                "staging", barred["since"],
                "Downloads stopped: staging limit reached",
                f"For {_span(waited)}. Files waiting to be encoded or uploaded "
                f"already use the whole staging limit "
                f"({_gb(self.config.disk_budget.max_staging_bytes)}).",
            )
        return Stall(
            "disk", barred["since"],
            "Downloads stopped: not enough free disk",
            f"For {_span(waited)}. {_gb(barred['free_bytes'])} free, and Settings "
            f"asks to always keep {_gb(barred['min_free_bytes'])} free. Free up "
            f"{_gb(barred['short_bytes'])} or lower \"Min free disk space (GB)\" "
            f"in Settings.",
        )

    def _work_waiting(self, states: set[JobState]) -> bool:
        root = getattr(self.config, "dropbox_root", None) or None
        try:
            return bool(self.db.get_dispatchable_jobs(
                states, limit=1, path_prefix=root,
            ))
        except Exception:
            return False
