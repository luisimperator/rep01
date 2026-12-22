"""
Daemon-side self-health agent.

Runs in a background thread every `interval_sec` (default 3h). Checks for
known failure patterns and applies the corresponding auto-fix without
operator intervention. Between the full checks it asks once a minute whether
anything is moving at all (see stall.py). Problems that need a person open (or
comment on) a GitHub Issue when the IncidentReporter is configured.
"""

from __future__ import annotations

import json
import logging
import re
import shutil
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .config import Config
    from .database import Database
    from .dispatcher import JobDispatcher
    from .dropbox_client import DropboxClient
    from .incidents import IncidentReporter
    from .stall import Stall, StallMonitor

logger = logging.getLogger(__name__)


@dataclass
class CheckResult:
    name: str
    ok: bool
    detail: str
    actions_taken: list[str] = field(default_factory=list)
    needs_human: bool = False
    # Wording without numbers for the GitHub issue title. Incidents are grouped
    # by title, so a count in it opens a new issue on every check.
    title: str = ""


class SelfHealthAgent(threading.Thread):
    """Periodic self-diagnosis + auto-fix + GitHub status reporting."""

    INITIAL_DELAY_SEC = 60         # let daemon settle before first check
    DEFAULT_INTERVAL_SEC = 3 * 3600
    REPORT_AGAIN_SEC = 24 * 3600
    STALL_TICK_SEC = 60            # how often to ask "is anything moving?"

    def __init__(
        self,
        config: "Config",
        db: "Database",
        dispatcher: "JobDispatcher",
        dropbox: "DropboxClient | None",
        reporter: "IncidentReporter | None",
        stop_event: threading.Event,
        interval_sec: int = DEFAULT_INTERVAL_SEC,
        stall_monitor: "StallMonitor | None" = None,
    ) -> None:
        super().__init__(name="self-health", daemon=True)
        self.config = config
        self.db = db
        self.dispatcher = dispatcher
        self.dropbox = dropbox
        self.reporter = reporter
        self.stop_event = stop_event
        self.interval_sec = interval_sec
        self.stall_monitor = stall_monitor
        self._stall: "Stall | None" = None
        self._reported_at: dict[str, float] = {}
        self._last_summary: dict | None = None
        # Visibility surface for /api/health and the dashboard.
        self._wake = threading.Event()
        self._running_check = False
        self._started_at = time.time()
        self._last_check_at: float | None = None
        self._next_check_at: float | None = None
        self._check_count = 0

    # --------------------------------------------------------- public state

    def trigger_now(self) -> None:
        """Wake the agent to run a check on the next loop iteration."""
        self._wake.set()

    def status(self) -> dict:
        """Snapshot of agent state for /api/health and the dashboard."""
        now = time.time()
        next_at = self._next_check_at
        next_in = max(0.0, next_at - now) if next_at else None
        return {
            "running": self.is_alive(),
            "running_check": self._running_check,
            "interval_sec": self.interval_sec,
            "started_at": self._started_at,
            "uptime_sec": max(0.0, now - self._started_at),
            "checks_run": self._check_count,
            "last_check_at": self._last_check_at,
            "last_check_age_sec": (
                max(0.0, now - self._last_check_at) if self._last_check_at else None
            ),
            "next_check_at": next_at,
            "next_check_in_sec": next_in,
            "last_summary": self._last_summary,
        }

    # ----------------------------------------------------------------- loop

    def run(self) -> None:
        logger.info(f"self-health agent started (interval={self.interval_sec}s)")
        # Wait briefly so the first check sees real telemetry, not a fresh boot.
        self._next_check_at = time.time() + self.INITIAL_DELAY_SEC
        if self._sleep(self.INITIAL_DELAY_SEC):
            return

        while not self.stop_event.is_set():
            self._last_check_at = time.time()
            self._running_check = True
            try:
                self.run_once()
                self._check_count += 1
            except Exception:
                logger.exception("self-health check crashed")
            finally:
                self._running_check = False

            self._next_check_at = time.time() + self.interval_sec
            if self._sleep(self.interval_sec):
                return

        logger.info("self-health agent stopped")

    def _sleep(self, sec: float) -> bool:
        """Wait up to `sec` seconds. Returns True if stop_event fired (caller
        should exit). Wakes early if trigger_now() was called."""
        deadline = time.monotonic() + sec
        next_tick = time.monotonic() + self.STALL_TICK_SEC
        while True:
            if self.stop_event.is_set():
                return True
            if time.monotonic() >= next_tick:
                self._stall_tick()
                next_tick = time.monotonic() + self.STALL_TICK_SEC
            if self._wake.is_set():
                self._wake.clear()
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            # Poll every 0.5s so trigger_now() and stop_event are responsive.
            self.stop_event.wait(min(0.5, remaining))

    def _stall_tick(self) -> None:
        """Notice a stop within minutes instead of at the next full check
        (6 hours apart on HEAVY7)."""
        if self.stall_monitor is None:
            return
        try:
            stall = self.stall_monitor.check()
        except Exception:
            logger.exception("stall check crashed")
            return
        before, self._stall = self._stall, stall
        if stall is not None and (before is None or before.kind != stall.kind):
            logger.error(f"STALLED — {stall.headline}. {stall.detail}")
            if self.reporter and self.reporter.enabled:
                self._report_needs_human(self._stall_result(stall))
        elif stall is None and before is not None:
            logger.info(f"stall over — was: {before.headline}")

    @staticmethod
    def _stall_result(stall: "Stall") -> CheckResult:
        return CheckResult(
            "progress", False, f"{stall.headline}. {stall.detail}",
            needs_human=True, title=stall.headline,
        )

    def _report_needs_human(self, r: CheckResult) -> None:
        # One report a day per problem; a lasting one shouldn't add a comment
        # at every check. The log and the dashboard always have it.
        key = f"{r.name}: {r.title or r.detail}"
        now = time.time()
        if now - self._reported_at.get(key, 0.0) < self.REPORT_AGAIN_SEC:
            return
        self._reported_at[key] = now
        self.reporter.report(
            kind="needs-human",
            summary=key,
            log_tail="\n".join([r.detail, *r.actions_taken]),
            context={"check": r.name},
        )

    def run_once(self) -> dict:
        """Run one round of checks + fixes; return the summary dict."""
        started = time.time()
        results: list[CheckResult] = [
            self._check_partials(),
            self._check_orphan_staging(),
            self._check_stuck_jobs(),
            self._check_transcode_health(),
            self._check_disk_pressure(),
            self._check_dropbox_connectivity(),
            self._check_progress(),
            self._check_kept_originals(),
            self._check_network_link(),
        ]

        summary = self._summarize(results, elapsed=time.time() - started)
        self._last_summary = summary

        # Always log a one-line summary so the local log makes sense even
        # without GitHub.
        logger.info(
            f"self-health: {summary['headline']} "
            f"(ok={summary['ok_checks']}/{summary['total_checks']}, "
            f"actions={len(summary['actions'])}, escalations={summary['escalations']})"
        )

        if self.reporter and self.reporter.enabled:
            # Only problems go to GitHub. "OK" every few hours piled 850
            # comments on one issue; the regular pulse is telemetry's job.
            for r in results:
                if r.needs_human:
                    self._report_needs_human(r)

        return summary

    # --------------------------------------------------------------- checks

    def _check_progress(self) -> CheckResult:
        """Work is waiting: is any of it moving?"""
        if self.stall_monitor is None:
            return CheckResult("progress", True, "not monitored")
        try:
            stall = self.stall_monitor.check()
        except Exception as e:
            return CheckResult("progress", False, f"check failed: {e}")
        if stall is None:
            return CheckResult("progress", True, "pipeline moving, paused or caught up")
        self._stall = stall
        return self._stall_result(stall)

    def _check_network_link(self) -> CheckResult:
        from .utils import network_link_mbps
        mbps = network_link_mbps()
        if mbps is None:
            return CheckResult("network", True, "link speed unknown")
        if mbps > 100:
            return CheckResult("network", True, f"link at {mbps} Mbps")
        return CheckResult(
            "network", False,
            f"network card connected at only {mbps} Mbps, which caps downloads "
            f"at about {mbps // 9} MB/s. Usually the cable or the switch port; "
            f"unplugging and plugging it back often restores 1000",
            needs_human=True, title="network card connected at 100 Mbps",
        )

    def _check_kept_originals(self) -> CheckResult:
        """Originals not deleted because their H.265 failed the last check."""
        from .reorganize import KEPT_ORIGINALS
        n = len(KEPT_ORIGINALS)
        if not n:
            return CheckResult("originals", True, "every replaced original checked out")
        return CheckResult(
            "originals", False,
            f"{n} original(s) kept in h264/ or wav/ because the replacement "
            f"failed the final check; the log lists them (search KEEPING)",
            needs_human=True,
            title="originals kept: replacement failed the final check",
        )

    def _check_partials(self) -> CheckResult:
        """Stale .partial files older than 7 days are dead weight; remove them."""
        staging = Path(self.config.local_staging_dir)
        if not staging.exists():
            return CheckResult("partials", True, "staging dir missing — skipping")

        cutoff = time.time() - 7 * 86400
        removed = 0
        bytes_freed = 0
        actions = []
        for p in staging.rglob("*.partial"):
            try:
                st = p.stat()
            except OSError:
                continue
            if st.st_mtime < cutoff:
                try:
                    p.unlink()
                    removed += 1
                    bytes_freed += st.st_size
                    actions.append(f"unlinked {p} ({_fmt_bytes(st.st_size)})")
                except OSError as e:
                    actions.append(f"could not unlink {p}: {e}")
        if removed:
            return CheckResult(
                "partials", True,
                f"cleaned {removed} stale .partial file(s) ({_fmt_bytes(bytes_freed)})",
                actions_taken=actions,
            )
        return CheckResult("partials", True, "no stale partials")

    def _check_orphan_staging(self) -> CheckResult:
        """Remove staging job_* dirs whose jobs are in terminal or FAILED state."""
        from .database import TERMINAL_STATES, JobState
        staging = Path(self.config.local_staging_dir)
        if not staging.exists():
            return CheckResult("orphan-staging", True, "staging dir missing — skipping")

        removable_states = TERMINAL_STATES | {JobState.FAILED}
        removed = 0
        bytes_freed = 0
        actions = []
        for d in staging.iterdir():
            if not d.is_dir() or not d.name.startswith("job_"):
                continue
            try:
                job_id = int(d.name.split("_", 1)[1])
            except (ValueError, IndexError):
                continue
            job = self.db.get_job(job_id)
            if job is None or job.state in removable_states:
                try:
                    dir_size = sum(f.stat().st_size for f in d.rglob("*") if f.is_file())
                    shutil.rmtree(d)
                    removed += 1
                    bytes_freed += dir_size
                    state_info = job.state if job else "missing"
                    actions.append(f"removed {d.name} ({_fmt_bytes(dir_size)}, state={state_info})")
                except Exception as e:
                    actions.append(f"could not remove {d.name}: {e}")

        if removed:
            return CheckResult(
                "orphan-staging", True,
                f"cleaned {removed} orphan staging dir(s) ({_fmt_bytes(bytes_freed)})",
                actions_taken=actions,
            )
        return CheckResult("orphan-staging", True, "no orphan staging dirs")

    def _check_stuck_jobs(self) -> CheckResult:
        """Jobs in DOWNLOADING/TRANSCODING/UPLOADING for >6h with no recent
        update are presumed dead; reset them to NEW so the dispatcher picks
        them up again. The watchdog handles in-flight timeouts within the
        per-stage SLA; this is the catch-all for anything that escapes."""
        from .database import JobState
        cutoff = datetime.now(timezone.utc) - timedelta(hours=6)
        stuck = []
        for state in (JobState.DOWNLOADING, JobState.TRANSCODING, JobState.UPLOADING):
            try:
                jobs = self.db.get_jobs_by_state(state, limit=100)
            except Exception as e:
                return CheckResult("stuck-jobs", False, f"db query failed: {e}")
            for job in jobs:
                if job.updated_at and job.updated_at < cutoff:
                    stuck.append((job, state.value))

        actions = []
        for job, state in stuck:
            try:
                self.db.update_job_state(
                    job.id, JobState.NEW,
                    error_message=f"reset by self-health: stuck in {state} since {job.updated_at}",
                )
                actions.append(f"reset job #{job.id} ({state} -> NEW): {job.dropbox_path}")
            except Exception as e:
                actions.append(f"could not reset job #{job.id}: {e}")

        if not stuck:
            return CheckResult("stuck-jobs", True, "no stuck jobs")
        return CheckResult(
            "stuck-jobs", True,
            f"reset {len(actions)} stuck job(s)",
            actions_taken=actions,
        )

    def _check_transcode_health(self) -> CheckResult:
        """Catastrophic-failure detector. If every recent transcode is failing
        the daemon is just burning Dropbox bandwidth re-downloading files
        it can't process. Pause the dispatcher and escalate to needs-human."""
        from .database import JobState
        try:
            stats = self.db.get_stats()
        except Exception as e:
            return CheckResult("transcode-health", False, f"db query failed: {e}")
        counts = stats.get("state_counts", {})
        done = counts.get(JobState.DONE.value, 0)
        failed = counts.get(JobState.FAILED.value, 0)
        active = counts.get(JobState.TRANSCODING.value, 0) + counts.get(JobState.NEW.value, 0)

        # Need a meaningful sample.
        if (done + failed) < 5:
            return CheckResult(
                "transcode-health", True,
                f"sample too small (done={done}, failed={failed}, active={active})",
            )

        success_rate = done / (done + failed) if (done + failed) else 0.0
        if success_rate < 0.10 and failed >= 5:
            actions = []
            try:
                self.dispatcher.pause(by="self-health (transcodes failing)")
                actions.append("paused dispatcher")
            except Exception as e:
                actions.append(f"could not pause dispatcher: {e}")
            return CheckResult(
                "transcode-health", False,
                f"catastrophic failure: {failed} failed / {done} done "
                f"(success rate {success_rate*100:.0f}%). Dispatcher paused.",
                actions_taken=actions,
                needs_human=True,
                title="almost every transcode is failing. Dispatcher paused.",
            )

        return CheckResult(
            "transcode-health", True,
            f"{done} done, {failed} failed ({success_rate*100:.0f}% success), {active} pending",
        )

    def _check_disk_pressure(self) -> CheckResult:
        """If the staging volume is tight, turn on disk_budget so the daemon
        stops downloading until capacity frees up."""
        try:
            staging = Path(self.config.local_staging_dir)
            usage = shutil.disk_usage(staging) if staging.exists() else None
        except OSError:
            usage = None
        if usage is None:
            return CheckResult("disk-pressure", True, "staging dir not present yet")

        free_pct = 100.0 * usage.free / usage.total
        if free_pct < 10.0 and not self.config.disk_budget.enabled:
            actions = []
            try:
                self.config.disk_budget.enabled = True
                _persist_yaml_kv(
                    Path("config.yaml"),
                    "disk_budget",
                    {"enabled": True},
                )
                actions.append(f"enabled disk_budget (free {free_pct:.1f}%)")
            except Exception as e:
                actions.append(f"could not enable disk_budget: {e}")
            return CheckResult(
                "disk-pressure", False,
                f"only {free_pct:.1f}% free on staging volume; enabled disk_budget",
                actions_taken=actions,
            )
        return CheckResult(
            "disk-pressure", True,
            f"{free_pct:.1f}% free on staging volume "
            f"({_fmt_bytes(usage.free)} / {_fmt_bytes(usage.total)})",
        )

    def _check_dropbox_connectivity(self) -> CheckResult:
        if self.dropbox is None:
            return CheckResult("dropbox", True, "not initialized")
        try:
            ok = self.dropbox.check_connection()
        except Exception as e:
            return CheckResult(
                "dropbox", False, f"connection check raised: {e}",
                needs_human=True, title="connection check raised an error",
            )
        if not ok:
            return CheckResult(
                "dropbox", False, "check_connection returned False",
                needs_human=True,
            )
        return CheckResult("dropbox", True, "connected")

    # ------------------------------------------------------- summarization

    def _summarize(self, results: list[CheckResult], elapsed: float) -> dict:
        actions: list[str] = []
        escalations = 0
        ok_checks = 0
        for r in results:
            actions.extend(r.actions_taken)
            if r.ok and not r.needs_human:
                ok_checks += 1
            if r.needs_human:
                escalations += 1
        if escalations:
            headline = "FAILURES — operator attention needed"
        elif actions:
            headline = "OK with auto-fixes applied"
        else:
            headline = "OK"
        return {
            "headline": headline,
            "ok_checks": ok_checks,
            "total_checks": len(results),
            "actions": actions,
            "escalations": escalations,
            "results": [
                {
                    "name": r.name,
                    "ok": r.ok,
                    "detail": r.detail,
                    "needs_human": r.needs_human,
                    "actions": r.actions_taken,
                }
                for r in results
            ],
            "elapsed_sec": round(elapsed, 2),
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }


# ---------------------------------------------------------------- helpers


def _fmt_bytes(n: int | float) -> str:
    if not n:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    i = 0
    n = float(n)
    while n >= 1024 and i < len(units) - 1:
        n /= 1024
        i += 1
    return f"{n:.2f} {units[i]}"


def _persist_yaml_kv(cfg_path: Path, top_key: str, sub: dict) -> None:
    """Best-effort update of a `top_key:` block inside config.yaml.

    Simple regex approach matching the rest of the codebase: replace the
    block if it exists, append it otherwise. Doesn't preserve in-block
    comments but keeps the rest of the file intact.
    """
    if not cfg_path.exists():
        return
    raw = cfg_path.read_text(encoding="utf-8")
    raw = re.sub(rf'(?ms)^{re.escape(top_key)}:\s*\n(?: {{2}}.*\n)*', '', raw)
    if raw and not raw.endswith("\n"):
        raw += "\n"
    raw += f"{top_key}:\n"
    for k, v in sub.items():
        if isinstance(v, bool):
            raw += f"  {k}: {'true' if v else 'false'}\n"
        elif isinstance(v, (int, float)):
            raw += f"  {k}: {v}\n"
        else:
            raw += f"  {k}: \"{v}\"\n"
    cfg_path.write_text(raw, encoding="utf-8")
