#!/usr/bin/env python3
"""
Dropbox Video Transcoder - CLI and Daemon

Main entry point for the transcoder application.
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Optional

# Cross-platform file locking
if sys.platform == 'win32':
    import msvcrt
    LOCK_EX = msvcrt.LK_NBLCK
    LOCK_UN = msvcrt.LK_UNLCK
else:
    import fcntl
    LOCK_EX = fcntl.LOCK_EX | fcntl.LOCK_NB
    LOCK_UN = fcntl.LOCK_UN

import click
from rich.console import Console
from rich.logging import RichHandler
from rich.table import Table

from .api import ApiServer
from .census import CensusWorker, DeepScanWorker
from .config import (
    Config,
    EncoderPreference,
    TranscodeProfile,
    load_config,
    lower_old_disk_reserve,
    save_example_config,
)
from .database import ACTIVE_STATES, Database, Job, JobState, TERMINAL_STATES
from .disk_budget import DiskBudget
from .dispatcher import JobDispatcher
from .dropbox_client import DropboxClient, make_client_from_config
from .encoder_detect import (
    EncoderType,
    detect_available_encoders,
    get_encoder_info_string,
    select_best_encoder,
)
from .rate_limit import TokenBucket
from .scanner import Scanner
from .updater import AutoUpdater, apply_update, detect_install_dir, installed_version
from .utils import SUBPROCESS_FLAGS
from .watchdog import HealthChecker, Watchdog
from .workers import AudioTranscoder, DownloadWorker, TranscodeWorker, UploadWorker
from .inventory import (
    FileCategory,
    Inventory,
    InventoryScanner,
    format_inventory_report,
    format_top_files,
)

console = Console()
logger = logging.getLogger(__name__)

# Exit code used when the daemon shuts down ON PURPOSE to be relaunched by
# its supervisor (auto-update restart). Nonzero so Task Scheduler's
# RestartOnFailure / systemd's Restart=on-failure treat the run as one to
# restart, not a clean stop.
RESTART_EXIT_CODE = 42


# transcoder.log rotation: 50 MB per file, 5 old files kept (~300 MB max).
LOG_MAX_BYTES = 50 * 1024 * 1024
LOG_BACKUP_COUNT = 5


def setup_logging(verbose: bool = False, log_file: Path | None = None) -> None:
    """Configure logging with Rich handler."""
    level = logging.DEBUG if verbose else logging.INFO

    handlers: list[logging.Handler] = [
        RichHandler(
            console=console,
            show_time=True,
            show_path=False,
            rich_tracebacks=True,
        )
    ]

    if log_file:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        # On Windows, FileHandler's default encoding is the local code page
        # (cp1252). Force UTF-8 so non-ASCII Dropbox paths don't crash logging.
        # Rotates at LOG_MAX_BYTES (v8.5.1): the plain FileHandler grew forever
        # (months of progress lines), and everything that tails the log paid
        # for it. A failed rename on Windows (file briefly open elsewhere) is
        # reported by logging and retried on the next record — never fatal.
        from logging.handlers import RotatingFileHandler
        file_handler = RotatingFileHandler(
            log_file, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUP_COUNT,
            encoding='utf-8',
        )
        file_handler.setFormatter(
            logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        )
        handlers.append(file_handler)

    logging.basicConfig(
        level=level,
        handlers=handlers,
        format="%(message)s",
    )

    # Reduce noise from libraries
    logging.getLogger("dropbox").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)


# Kept open for the whole process so faulthandler can write to it mid-crash.
_crash_log_fh = None


def install_crash_handler(log_dir: Path) -> None:
    """Last-resort crash diagnostics for the headless (pythonw) daemon.

    Under pythonw there is no console, so an unhandled Python exception or a
    native fault in a linked library (e.g. the QSV/ffmpeg layer) leaves no
    trace: the process just vanishes and Task Scheduler restarts it. We append
    a full traceback to <log_dir>/crash.log so the *next* silent death leaves a
    body to autopsy. Purely additive — never let diagnostics break startup.
    """
    global _crash_log_fh
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
        crash_log = log_dir / 'crash.log'
        # Line-buffered; faulthandler writes to this fd directly while the
        # interpreter is crashing, when no Python code can run.
        _crash_log_fh = open(crash_log, 'a', encoding='utf-8', buffering=1)
    except Exception:  # pragma: no cover — diagnostics must not crash startup
        logger.warning("Could not open crash.log; crash diagnostics disabled",
                       exc_info=True)
        return

    import faulthandler
    faulthandler.enable(file=_crash_log_fh, all_threads=True)

    def _record(exc_type, exc_value, exc_tb, source: str) -> None:
        import traceback
        from datetime import datetime
        _crash_log_fh.write(
            f"\n{'=' * 72}\n{datetime.now().isoformat()} — UNHANDLED EXCEPTION "
            f"({source}, pid {os.getpid()})\n{'=' * 72}\n"
        )
        traceback.print_exception(exc_type, exc_value, exc_tb, file=_crash_log_fh)
        _crash_log_fh.flush()
        logger.critical("Unhandled exception (%s) — written to crash.log",
                        source, exc_info=(exc_type, exc_value, exc_tb))

    def _excepthook(exc_type, exc_value, exc_tb) -> None:
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc_value, exc_tb)
            return
        _record(exc_type, exc_value, exc_tb, "main thread")

    sys.excepthook = _excepthook

    def _thread_excepthook(args) -> None:
        if issubclass(args.exc_type, (KeyboardInterrupt, SystemExit)):
            return
        name = args.thread.name if args.thread else "?"
        _record(args.exc_type, args.exc_value, args.exc_traceback,
                f"thread '{name}'")

    threading.excepthook = _thread_excepthook
    logger.info("Crash diagnostics armed → %s", crash_log)


class Daemon:
    """Main daemon that orchestrates the transcoding pipeline."""

    def __init__(self, config: Config):
        """Initialize daemon with configuration."""
        self.config = config
        self.db: Database | None = None
        self.dropbox: DropboxClient | None = None
        self.scanner: Scanner | None = None
        self.dispatcher: JobDispatcher | None = None
        self.rate_limiter: TokenBucket | None = None
        self.disk_budget: DiskBudget | None = None
        self.claims = None  # ClaimStore | None, set in setup() when coordination on
        self.api_server: ApiServer | None = None
        self.census_worker: CensusWorker | None = None
        self.deep_scan: DeepScanWorker | None = None
        self.incident_reporter = None  # IncidentReporter | None, set in setup()
        self.stall_monitor = None  # StallMonitor | None, set in start_workers()
        self.auto_updater = None  # AutoUpdater | None, set in setup()
        self.restart_requested = False
        self.stop_event = threading.Event()
        self.scan_trigger = threading.Event()
        self.started_at = time.time()
        self.workers: list[threading.Thread] = []
        self._lock_fd: int | None = None
        # Surface the last scan error so the dashboard can flag a stuck scan
        # rather than silently showing entries_seen=0 forever.
        self.last_scan_error: str | None = None
        self.last_scan_error_at: float | None = None

    def acquire_lock(self) -> bool:
        """Acquire exclusive lock to prevent multiple instances."""
        try:
            self.config.lockfile_path.parent.mkdir(parents=True, exist_ok=True)
            self._lock_fd = open(str(self.config.lockfile_path), 'w')
            if sys.platform == 'win32':
                msvcrt.locking(self._lock_fd.fileno(), LOCK_EX, 1)
            else:
                fcntl.flock(self._lock_fd.fileno(), LOCK_EX)
            self._lock_fd.write(str(os.getpid()))
            self._lock_fd.flush()
            return True
        except (OSError, IOError):
            return False

    def release_lock(self) -> None:
        """Release exclusive lock."""
        if self._lock_fd is not None:
            try:
                if sys.platform == 'win32':
                    msvcrt.locking(self._lock_fd.fileno(), LOCK_UN, 1)
                else:
                    fcntl.flock(self._lock_fd.fileno(), LOCK_UN)
                self._lock_fd.close()
                self.config.lockfile_path.unlink(missing_ok=True)
            except Exception:
                pass
            self._lock_fd = None

    def setup(self) -> None:
        """Initialize components."""
        self.config.ensure_directories()

        # Database
        self.db = Database(self.config.database_path)
        self.db.initialize()

        # Recover any interrupted jobs
        recovered = self.db.recover_active_jobs()
        if recovered:
            logger.info(f"Recovered {recovered} interrupted jobs")
        # v8.5.0: fast-lane folders lost their size/bitrate floors — revive
        # the ones skipped under the old rules.
        revived = self.db.requeue_priority_skips(list(self.config.priority.paths or []))
        if revived:
            logger.info(
                f"fast lane: requeued {revived} job(s) previously skipped "
                f"as too small / low bitrate"
            )

        # v8.6.0: short clips no longer fail over one missing frame.
        short_clips = self.db.requeue_short_clip_skips()
        if short_clips:
            logger.info(
                f"requeued {short_clips} file(s) wrongly marked corrupt "
                f"(clip a frame short, or ffprobe timed out)"
            )

        audio = self.db.requeue_unretried_audio(self.config.watchdog.max_retries)
        if audio:
            logger.info(f"requeued {audio} audio job(s) that had failed without a retry")

        # Kill any orphan ffmpeg.exe left behind by a previous daemon instance
        # that was terminated abruptly (Task Scheduler restart, manual kill,
        # etc). Orphans keep grinding on the GPU/CPU and tank the new
        # daemon's transcode throughput. This is a startup-only sweep — once
        # the new workers spawn ffmpeg they're tracked properly via Popen.
        try:
            from .api import _kill_all_ffmpeg
            killed = _kill_all_ffmpeg()
            if killed:
                logger.warning(
                    f"killed {killed} orphan ffmpeg.exe process(es) from previous "
                    f"daemon instance(s) — they would have starved the new transcodes"
                )
        except Exception as e:
            logger.warning(f"orphan ffmpeg sweep failed: {e}")

        # Drop disk reservations for jobs that are no longer in flight after
        # recovery, so the staging budget doesn't leak across restarts.
        pruned = self.db.prune_stale_disk_reservations(ACTIVE_STATES)
        if pruned:
            logger.info(f"Pruned {pruned} stale disk reservations")

        # Rate-limit Dropbox API calls so we don't get throttled at scale
        self.rate_limiter = TokenBucket(
            rate_per_min=self.config.dropbox_api.rate_per_min,
            burst=self.config.dropbox_api.burst,
            name="dropbox",
        )

        # Dropbox client (refresh-token mode if configured, else short-lived)
        if not self.config.has_dropbox_auth():
            raise RuntimeError(
                "Dropbox auth missing. Run `hd auth` to set up a refresh "
                "token, or set dropbox_token in config.yaml."
            )
        self.dropbox = make_client_from_config(self.config, rate_limiter=self.rate_limiter)
        if not self.dropbox.check_connection():
            raise RuntimeError(
                "Failed to connect to Dropbox. If your token expired, "
                "run `hd auth` to set up a long-lived refresh token."
            )

        # Scanner (shares the daemon stop_event so bulk passes bail cleanly)
        self.scanner = Scanner(self.config, self.db, self.dropbox, self.stop_event)

        # Central job dispatcher feeds bounded queues consumed by workers
        self.dispatcher = JobDispatcher(self.config, self.db, self.stop_event)

        # v8.6.1: once per machine, so going back to 1200 GB later sticks.
        if not self.db.get_setting("disk_reserve_lowered"):
            before = self.config.disk_budget.min_free_bytes
            if lower_old_disk_reserve(self.config):
                self.db.set_setting("disk_reserve_lowered", "1")
            after = self.config.disk_budget.min_free_bytes
            if after != before:
                logger.info(
                    f"disk reserve lowered from {before / 1e9:.0f} GB (old default) "
                    f"to {after / 1e9:.0f} GB; change it in Settings"
                )

        # Staging-disk budget. Disabled by default; flip config.disk_budget.enabled
        # to stall new downloads when near the cap.
        self.disk_budget = DiskBudget(
            staging_dir=self.config.local_staging_dir,
            db=self.db,
            max_staging_bytes=self.config.disk_budget.max_staging_bytes,
            min_free_bytes=self.config.disk_budget.min_free_bytes,
            poll_interval_sec=self.config.disk_budget.poll_interval_sec,
            enabled=self.config.disk_budget.enabled,
        )

        # Select encoder once. We pass verify=False because the synthetic
        # 64x64 testsrc clip in verify_encoder_works trips up some hardware
        # encoders (notably hevc_qsv with non-standard input formats) even
        # when they encode real footage fine; using the detection result
        # alone is more reliable in practice.
        encoder = select_best_encoder(self.config, verify=False)
        self._selected_encoder = encoder
        logger.info(f"Using encoder: {encoder.value}")
        # Log which ffmpeg binary will be used so empty-stderr failures
        # don't leave us guessing whether it's the bootstrap-installed copy
        # or some other one inherited via PATH.
        try:
            import subprocess as _sp
            ffmpeg_path = str(self.config.ffmpeg_path)
            r = _sp.run(
                [ffmpeg_path, "-version"],
                capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=10,
            )
            first_line = (r.stdout or r.stderr or "").splitlines()[0:1]
            logger.info(
                f"ffmpeg path: {ffmpeg_path} | "
                f"{first_line[0] if first_line else '(no version output)'}"
            )
        except Exception as e:
            logger.warning(f"could not probe ffmpeg at startup: {e}")

        # Synthetic transcode sanity check: encode 1s of color source via
        # libx265 to /null. If THIS fails, ffmpeg itself is broken (missing
        # DLL, AV blocking, wrong cwd, etc) and every job will fail too.
        try:
            import subprocess as _sp
            sanity = _sp.run(
                [
                    str(self.config.ffmpeg_path), "-hide_banner", "-y",
                    "-f", "lavfi", "-i", "color=size=320x240:rate=30:duration=1",
                    "-c:v", "libx265", "-preset", "ultrafast",
                    "-f", "null", "-",
                ],
                capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=30,
            )
            if sanity.returncode == 0:
                logger.info("ffmpeg sanity transcode: PASS (libx265 works on this machine)")
            else:
                tail = (sanity.stderr or sanity.stdout or "(no output)").strip().splitlines()[-10:]
                logger.error(
                    f"ffmpeg sanity transcode FAILED with code {sanity.returncode}. "
                    f"This means real transcodes will also fail. Last lines:\n"
                    + "\n".join("  | " + ln for ln in tail)
                )
        except Exception as e:
            logger.warning(f"could not run ffmpeg sanity transcode: {e}")

        # Periodic GitHub release check; the HTTP API surfaces the result once
        # it lands in the settings table. With auto_apply on it also pulls a
        # newer release in place and restarts the daemon to load it.
        if self.config.updater.enabled:
            upd = self.config.updater
            install_dir = detect_install_dir()
            self.auto_updater = AutoUpdater(
                self.db,
                upd.github_repo,
                self.stop_event,
                timeout_sec=upd.check_timeout_sec,
                interval_sec=upd.check_interval_sec,
                auto_apply=upd.auto_apply,
                install_dir=install_dir,
                request_restart=self.request_restart,
                token=self.config.github_token(),
            )
            self.auto_updater.start()
            self.workers.append(self.auto_updater)
            logger.info(
                "updater: check every %ds, auto_apply=%s (install dir: %s)",
                int(upd.check_interval_sec),
                "ON" if upd.auto_apply else "off",
                install_dir or "not a git checkout — apply disabled",
            )

        # Auto-incident reporter: opens GitHub Issues on transcode/scan
        # failures so the operator (and any AI assistant tailing the repo)
        # sees them without manual log copying. Disabled if no token.
        from .incidents import IncidentReporter
        from . import __version__
        inc = self.config.incidents
        token = (inc.github_token or "").strip() or os.environ.get("GITHUB_TOKEN", "")
        # Diagnostic: dump exactly what we read so 'OFF' surprises are
        # debuggable without inspecting config.yaml on the user's box.
        logger.info(
            f"incidents config: enabled={inc.enabled}, repo={inc.github_repo!r}, "
            f"token_present={bool(token)} (yaml={bool((inc.github_token or '').strip())}, "
            f"env={bool(os.environ.get('GITHUB_TOKEN'))}), throttle_sec={inc.throttle_sec}"
        )
        if inc.enabled and token:
            self.incident_reporter = IncidentReporter(
                repo=inc.github_repo,
                token=token,
                throttle_sec=inc.throttle_sec,
                version=__version__,
            )
            logger.info(f"incident reporter: ON (repo={inc.github_repo})")
        else:
            logger.info("incident reporter: OFF (set incidents.enabled + github_token to turn on)")

    def start_workers(self) -> None:
        """Start the dispatcher and all worker threads."""
        assert self.db is not None
        assert self.dropbox is not None
        assert self.scanner is not None
        assert self.dispatcher is not None

        # Dispatcher must be running before workers try to consume
        self.dispatcher.start()
        self.workers.append(self.dispatcher)

        # Start the status API (loopback) so the GUI / curl can inspect us
        self.api_server = ApiServer(
            config=self.config,
            db=self.db,
            dispatcher=self.dispatcher,
            scan_trigger=self.scan_trigger,
            started_at_epoch=self.started_at,
        )
        # Expose the daemon back to the API so /api/status can read scan errors.
        self.api_server.daemon = self
        # Auto-generate an access token if the user opted into LAN access
        # (bind != loopback) and didn't set one. Persist it to config.yaml so
        # they can copy it from there on demand.
        if self.config.api.bind not in ("127.0.0.1", "localhost", "::1") and \
                not self.config.api.access_token.strip():
            import secrets as _secrets
            new_token = _secrets.token_urlsafe(24)
            self.config.api.access_token = new_token
            try:
                from .self_health import _persist_yaml_kv
                cfg_path = Path("config.yaml")
                if not cfg_path.exists():
                    # Try the user's HeavyDrops install dir
                    cfg_path = Path.home() / "HeavyDrops" / "config.yaml"
                if cfg_path.exists():
                    _persist_yaml_kv(cfg_path, "api", {
                        "enabled": self.config.api.enabled,
                        "bind": self.config.api.bind,
                        "port": self.config.api.port,
                        "access_token": new_token,
                    })
                    logger.info(f"generated api.access_token and saved to {cfg_path}")
                else:
                    logger.warning(
                        "generated api.access_token but could not locate config.yaml "
                        "to persist it; copy this token to api.access_token: %s",
                        new_token,
                    )
            except Exception as e:
                logger.warning(f"could not persist api.access_token: {e}")

        self.api_server.start()

        # Self-health agent: 3-hour autonomous loop that detects + fixes
        # known failure patterns and posts a recurring status report so
        # the operator (and any AI assistant subscribed to the repo) sees
        # what's happening without having to copy log files by hand.
        from .self_health import SelfHealthAgent
        from .stall import StallMonitor
        self.stall_monitor = StallMonitor(
            self.config, self.db, self.dispatcher, self.disk_budget,
        )
        interval_sec = max(60, int(self.config.incidents.health_check_interval_minutes) * 60)
        self.self_health = SelfHealthAgent(
            config=self.config,
            db=self.db,
            dispatcher=self.dispatcher,
            dropbox=self.dropbox,
            reporter=self.incident_reporter,
            stop_event=self.stop_event,
            interval_sec=interval_sec,
            stall_monitor=self.stall_monitor,
        )
        self.self_health.start()
        logger.info(
            f"self-health agent armed "
            f"(interval={self.config.incidents.health_check_interval_minutes}min)"
        )

        # Cross-machine claim coordination — only when several machines share
        # one Dropbox pool. Built before the download workers so they can
        # consult it; the reconciler heartbeats/releases claims out of band.
        coord = self.config.coordination
        if coord.enabled:
            import socket as _socket
            from .claims import ClaimStore, ClaimReconciler
            pc = (coord.pc_name or "").strip() or _socket.gethostname()
            self.claims = ClaimStore(
                self.dropbox,
                folder=coord.claims_folder,
                pc_name=pc,
                ttl_minutes=coord.claim_ttl_minutes,
            )
            # Re-adopt claims for jobs already in flight after a restart.
            try:
                active = self.db.get_jobs_by_states(ACTIVE_STATES, limit=100_000)
                self.claims.seed_held(j.dropbox_path for j in active)
            except Exception:
                logger.warning("claims: initial seed failed", exc_info=True)
            reconciler = ClaimReconciler(
                self.claims, self.db, ACTIVE_STATES, self.stop_event,
                interval_sec=max(30, coord.heartbeat_minutes * 60),
            )
            reconciler.start()
            self.workers.append(reconciler)
            logger.info(
                "claims: coordination ON as '%s' (folder=%s, ttl=%dm)",
                pc, coord.claims_folder, coord.claim_ttl_minutes,
            )

        # Download workers
        for i in range(self.config.concurrency.download_workers):
            worker = DownloadWorker(
                i,
                self.config,
                self.db,
                self.dropbox,
                self.scanner,
                self.stop_event,
                self.dispatcher,
                disk_budget=self.disk_budget,
                claims=self.claims,
            )
            worker.start()
            self.workers.append(worker)

        # Transcode workers — reuse the encoder picked above so log + behavior
        # agree. Workers still hold a fallback path via select_best_encoder
        # inside _transcode_job for jobs created before encoder detection.
        encoder = self._selected_encoder
        for i in range(self.config.concurrency.transcode_workers):
            worker = TranscodeWorker(
                i,
                self.config,
                self.db,
                self.stop_event,
                self.dispatcher,
                encoder=encoder,
                disk_budget=self.disk_budget,
                incident_reporter=self.incident_reporter,
            )
            worker.start()
            self.workers.append(worker)

        # Fast-lane transcoder (v8.4.0): one extra worker that only ever takes
        # priority (Podfactory) jobs, so they never queue behind an hour-long
        # backlog encode. Pausing/night mode still stops it like the others.
        prio = self.config.priority
        if prio.paths and prio.dedicated_transcoder:
            worker = TranscodeWorker(
                "fast",
                self.config,
                self.db,
                self.stop_event,
                self.dispatcher,
                encoder=encoder,
                disk_budget=self.disk_budget,
                incident_reporter=self.incident_reporter,
            )
            worker.priority_only = True
            worker.start()
            self.workers.append(worker)
            logger.info(
                "fast lane: priority paths %s — dedicated transcoder on, "
                "proxy_only=%s", prio.paths, prio.proxy_only,
            )

        # Audio transcoders (CPU only, parallel to QSV/NVENC video pool)
        if self.config.audio.enabled:
            for i in range(self.config.concurrency.audio_workers):
                worker = AudioTranscoder(
                    i,
                    self.config,
                    self.db,
                    self.stop_event,
                    self.dispatcher,
                    disk_budget=self.disk_budget,
                )
                worker.start()
                self.workers.append(worker)

        # Upload workers
        for i in range(self.config.concurrency.upload_workers):
            worker = UploadWorker(
                i,
                self.config,
                self.db,
                self.dropbox,
                self.stop_event,
                self.dispatcher,
                disk_budget=self.disk_budget,
            )
            worker.start()
            self.workers.append(worker)

        # Watchdog. Gets the pipeline workers so a stage timeout kills the
        # offending job's in-flight process (ffmpeg / download stream) instead
        # of flipping DB state under a still-running zombie, and the disk
        # budget so orphaned timeouts release their staging reservation.
        watchdog = Watchdog(
            self.config,
            self.db,
            self.stop_event,
            workers=list(self.workers),
            disk_budget=self.disk_budget,
        )
        watchdog.start()
        self.workers.append(watchdog)

        # Reduction-map census worker (daily walk + on-demand) and the
        # on-demand deep-scan probe worker. Census shares the daemon's
        # stop_event so it bails cleanly during shutdown; deep scan is
        # idle until a user hits /api/deep-scan/start.
        if self.config.census.enabled:
            self.census_worker = CensusWorker(
                self.config, self.db, self.dropbox, self.stop_event,
            )
            self.census_worker.start()
            self.workers.append(self.census_worker)
        # Daily sweep of projects that went cold (v8.5.0): deferred swaps +
        # Proxies/ and Premiere preview caches, one tree walk at 03:00.
        self.cold_sweep = None
        if self.config.cold_sweep.enabled and self.dropbox is not None:
            from .cold_sweep import ColdSweepWorker
            self.cold_sweep = ColdSweepWorker(
                self.config, self.db, self.dropbox, self.stop_event,
                dispatcher=self.dispatcher,
            )
            self.cold_sweep.start()
            self.workers.append(self.cold_sweep)
        # v8.6.2: second look at the videos once marked unreadable without a
        # recorded reason.
        if self.dropbox is not None:
            from .recheck import CorruptRecheck
            recheck = CorruptRecheck(
                self.config, self.db, self.dropbox, self.stop_event,
                dispatcher=self.dispatcher,
            )
            recheck.start()
            self.workers.append(recheck)
        self.deep_scan = DeepScanWorker(
            self.config, self.db, self.dropbox, self.stop_event,
            dispatcher=self.dispatcher,
        )

        # Availability gating: on the editors' machines this keeps the
        # pipeline asleep (and the GPU free) outside the night window or while
        # someone is at the keyboard. Off by default → dedicated box runs 24/7.
        if self.config.availability.enabled:
            from .availability import AvailabilityWorker
            from .api import _kill_all_ffmpeg
            avail = AvailabilityWorker(
                self.config, self.dispatcher, self.stop_event, _kill_all_ffmpeg,
            )
            avail.start()
            self.workers.append(avail)

        # Remote health telemetry: publish a status snapshot to GitHub on a
        # timer so the daemon can be watched without copying logs by hand.
        # Reuses the incidents token (or GITHUB_TOKEN) when none is set here.
        tele = self.config.telemetry
        if tele.enabled:
            from .telemetry import StatusPublisher
            publisher = StatusPublisher(
                self.config, self.db, self.stop_event, self.config.log_dir,
                self.config.github_token(),
                stall_monitor=self.stall_monitor,
                dispatcher=self.dispatcher,
            )
            publisher.start()
            self.workers.append(publisher)

        audio_n = self.config.concurrency.audio_workers if self.config.audio.enabled else 0
        logger.info(
            f"Started dispatcher + {len(self.workers) - 2} workers + watchdog: "
            f"{self.config.concurrency.download_workers} download, "
            f"{self.config.concurrency.transcode_workers} transcode, "
            f"{audio_n} audio, "
            f"{self.config.concurrency.upload_workers} upload"
        )

    def run_scan_loop(self) -> None:
        """Run periodic scanning; /api/scan-now shortens the inter-scan sleep."""
        assert self.scanner is not None

        scans_since_dotu_sweep = 0

        while not self.stop_event.is_set():
            try:
                logger.info("Starting scan...")
                stats = self.scanner.scan()
                logger.info(
                    f"Scan complete: {stats['new']} new, "
                    f"{stats['waiting_stable']} waiting, "
                    f"{stats['skipped_small']} too small"
                )
                self.last_scan_error = None
            except Exception as e:
                logger.error(f"Scan error: {e}")
                self.last_scan_error = str(e)
                self.last_scan_error_at = time.time()
                if self.incident_reporter is not None:
                    self.incident_reporter.report(
                        kind="scan-fail",
                        summary=str(e),
                        log_tail="",
                        context={
                            "dropbox_root": self.config.dropbox_root,
                            "namespace": getattr(self.dropbox, "namespace", "unknown") if self.dropbox else "n/a",
                        },
                    )

            # Periodic ._ sweep across the configured target folders. Catches
            # files that arrived AFTER a per-folder reorganize batch already
            # ran (the per-batch hook only fires once per batch). Disabled
            # when the user sets sweep_every_n_scans = 0.
            #
            # v8.4.0: runs on its own thread. The sweep walks the WHOLE tree
            # (~1M entries, ~75 min on HEAVY7); inline it pushed every scan
            # ~85 min apart, so a new file waited hours for its stability
            # checks. One sweep at a time — a new one is skipped while the
            # previous is still walking.
            scans_since_dotu_sweep += 1
            sweep_every = self.config.cleanup_dot_underscore_sweep_every_n_scans
            if (
                self.config.cleanup_dot_underscore
                and self.dropbox is not None
                and sweep_every > 0
                and scans_since_dotu_sweep >= sweep_every
                and self._dot_underscore_sweep_due()
            ):
                if self._start_dot_underscore_sweep():
                    scans_since_dotu_sweep = 0

            # Sleep until either stop or scan-now trigger fires
            self.scan_trigger.clear()
            deadline = time.monotonic() + self.config.concurrency.scan_interval_sec
            while not self.stop_event.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if self.scan_trigger.wait(timeout=min(remaining, 1.0)):
                    logger.info("scan-now triggered via API")
                    break

    _DOTU_LAST_SETTING = "dot_underscore_sweep.finished_at"

    def _dot_underscore_sweep_due(self) -> bool:
        """False while the last whole-tree ._ pass is recent enough.

        The nightly cold sweep runs the same pass over the same listing, so a
        completed one counts. Kept in the DB: a restart doesn't reset it.
        """
        gap = self.config.cleanup_dot_underscore_min_interval_hours * 3600
        if gap <= 0:
            return True
        try:
            last = float(self.db.get_setting(self._DOTU_LAST_SETTING) or 0)
        except (TypeError, ValueError):
            last = 0.0
        cold = getattr(self, "cold_sweep", None)
        if cold is not None:
            done = cold.status().get("last") or {}
            if done.get("status") == "done":
                last = max(last, float(done.get("finished_at") or 0))
        return time.time() - last >= gap

    def _start_dot_underscore_sweep(self) -> bool:
        """Launch the ._ sweep in the background. False if one is still running."""
        prev = getattr(self, "_dotu_sweep_thread", None)
        if prev is not None and prev.is_alive():
            return False
        self._dotu_sweep_thread = threading.Thread(
            target=self._run_dot_underscore_sweep,
            name="dotu-sweep",
            daemon=True,
        )
        self._dotu_sweep_thread.start()
        return True

    def _run_dot_underscore_sweep(self) -> None:
        try:
            from .reorganize import sweep_dot_underscore_under_root
            results = sweep_dot_underscore_under_root(
                self.dropbox,
                self.config.dropbox_root,
                self.config.cleanup_dot_underscore_delete_after_seconds,
                self.config.dot_underscore_target_folder_names,
                max_size_bytes=self.config.dot_underscore_max_size_bytes,
            )
            self.db.set_setting(self._DOTU_LAST_SETTING, str(time.time()))
            if results:
                total = sum(results.values())
                logger.info(
                    f"._ sweep: quarantined {total} file(s) across "
                    f"{len(results)} folder(s)"
                )
        except Exception as e:
            logger.warning(f"._ sweep failed: {e}")

    def request_restart(self, reason: str) -> None:
        """Shut down gracefully and get relaunched by the service supervisor.

        Used by the auto-updater after pulling a new release: the running
        process keeps the old code in memory, so a restart is the only way to
        load it. In-flight jobs are safe — startup recovery requeues them and
        reuses already-downloaded staging files.
        """
        logger.info(f"daemon restart requested: {reason}")
        self.restart_requested = True
        self.stop_event.set()

    def stop(self) -> None:
        """Signal all workers to stop."""
        logger.info("Stopping daemon...")
        self.stop_event.set()

        # Tear down the HTTP server first so new requests don't block shutdown
        if self.api_server is not None:
            self.api_server.shutdown()

        # Wait for workers
        for worker in self.workers:
            worker.join(timeout=30)

        if self.db:
            self.db.close()

        self.release_lock()
        logger.info("Daemon stopped")

    def run(self) -> None:
        """Run the daemon."""
        if not self.acquire_lock():
            console.print("[red]Another instance is already running[/red]")
            sys.exit(1)

        # First thing after winning the lock: make sure the keepalive task
        # exists, so even a crash later in setup() gets auto-revived.
        self._ensure_keepalive_task()

        try:
            self.setup()
            self.start_workers()
            self.run_scan_loop()
        finally:
            self.stop()

        if self.restart_requested:
            self._exit_for_restart()

    def _exit_for_restart(self) -> None:
        """Exit so the service supervisor relaunches us with the new code.

        On Windows a detached helper waits for this pid to die and then runs
        ``schtasks /Run`` on the daemon's scheduled task for an immediate
        relaunch. The keepalive task (see _ensure_keepalive_task) is the real
        safety net: Task Scheduler treats a self-exited process as "completed"
        regardless of exit code, so RestartOnFailure never fires for an
        application exit — v8.3.0 relied on it and stayed down. Double starts
        are harmless: the task ignores new instances while running and the
        daemon holds a lockfile.
        """
        # Don't leave in-flight ffmpeg grinding as orphans across the restart
        # gap; startup recovery requeues their jobs anyway.
        try:
            from .api import _kill_all_ffmpeg
            _kill_all_ffmpeg()
        except Exception:
            logger.warning("could not kill in-flight ffmpeg before restart",
                           exc_info=True)

        if sys.platform == "win32":
            # The helper below never worked on HEAVY7: Task Scheduler takes it
            # down together with the task it belongs to, and each update left
            # the daemon off until the 30-minute keepalive (log of 2026-12-07
            # and 12-22). The keepalive runs outside, so have it knock every
            # minute until the new version boots and sets it back to 30.
            self._ensure_keepalive_task(every_min=1)

            task = self.config.updater.windows_task_name
            script = (
                f"$p = Get-Process -Id {os.getpid()} -ErrorAction SilentlyContinue; "
                "if ($p) { $p.WaitForExit() }; "
                "Start-Sleep -Seconds 3; "
                f"schtasks /Run /TN \"{task}\""
            )
            # DETACHED_PROCESS must NOT be combined with CREATE_NO_WINDOW:
            # the pair is an invalid CreateProcess combination and the spawn
            # fails outright — exactly how v8.3.0's helper died unarmed.
            # DETACHED_PROCESS alone already means "no console".
            flags = (
                getattr(subprocess, "DETACHED_PROCESS", 0)
                | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            )
            try:
                subprocess.Popen(
                    ["powershell", "-NoProfile", "-WindowStyle", "Hidden",
                     "-Command", script],
                    creationflags=flags,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    close_fds=True,
                )
                logger.info(
                    "restart helper armed: schtasks /Run /TN %s after exit", task
                )
            except Exception:
                logger.warning(
                    "could not arm the restart helper; the keepalive task "
                    "revives the daemon within 30 min", exc_info=True,
                )

        logger.info("exiting with code %d for supervisor restart",
                    RESTART_EXIT_CODE)
        # Hard exit: sys.exit() only ends the main thread and any lingering
        # non-daemon thread would keep a half-dead process holding the task
        # slot (Task Scheduler then thinks it's still running and never
        # relaunches). os._exit guarantees the process actually dies.
        logging.shutdown()
        os._exit(RESTART_EXIT_CODE)

    def _ensure_keepalive_task(self, every_min: int = 30) -> None:
        """Register the Windows keepalive task that revives a dead daemon.

        A second scheduled task ("<task>Keepalive") runs every 30 min and
        just does ``schtasks /Run`` on the daemon's task: a no-op while the
        daemon is alive (IgnoreNew + lockfile), a guaranteed revival within
        30 min when it's down — auto-update restarts, crashes, whatever.
        This is the net that actually works: Task Scheduler's own
        RestartOnFailure ignores application exit codes (a self-exited
        process counts as "completed"), which left v8.3.0 down after its
        update restart. Idempotent (/F) — re-registered on every boot.
        """
        if sys.platform != "win32":
            return
        task = self.config.updater.windows_task_name
        keepalive = f"{task}Keepalive"
        cmd = [
            "schtasks", "/Create", "/F",
            "/SC", "MINUTE", "/MO", str(every_min),
            "/TN", keepalive,
            "/TR", f'schtasks /Run /TN "{task}"',
        ]
        try:
            r = subprocess.run(
                cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
                **SUBPROCESS_FLAGS,
            )
            if r.returncode == 0:
                logger.info(
                    "keepalive task '%s' registered: revives the daemon "
                    "within %d min whenever it's down", keepalive, every_min,
                )
            else:
                logger.warning(
                    "could not register keepalive task '%s': %s",
                    keepalive, (r.stderr or r.stdout or "").strip(),
                )
        except Exception:
            logger.warning("keepalive task registration failed", exc_info=True)


# Click CLI
@click.group()
@click.option('-c', '--config', 'config_path', type=click.Path(exists=True),
              help='Path to config file')
@click.option('-v', '--verbose', is_flag=True, help='Enable verbose logging')
@click.pass_context
def cli(ctx: click.Context, config_path: str | None, verbose: bool) -> None:
    """Dropbox Video Transcoder - H.264 to H.265/HEVC transcoding daemon."""
    ctx.ensure_object(dict)
    ctx.obj['config_path'] = config_path
    ctx.obj['verbose'] = verbose


@cli.command()
@click.pass_context
def start(ctx: click.Context) -> None:
    """Start the transcoder daemon (foreground)."""
    config_path = ctx.obj.get('config_path')
    verbose = ctx.obj.get('verbose', False)

    config = load_config(config_path)
    setup_logging(verbose, config.log_dir / 'transcoder.log')
    install_crash_handler(config.log_dir)

    daemon = Daemon(config)

    # Setup signal handlers
    def signal_handler(signum: int, frame: any) -> None:
        logger.info(f"Received signal {signum}, shutting down...")
        daemon.stop()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    console.print("[green]Starting Dropbox Video Transcoder...[/green]")
    daemon.run()


@cli.command('run-once')
@click.pass_context
def run_once(ctx: click.Context) -> None:
    """Run a single scan and process iteration."""
    config_path = ctx.obj.get('config_path')
    verbose = ctx.obj.get('verbose', False)

    config = load_config(config_path)
    setup_logging(verbose)
    config.ensure_directories()

    # Initialize
    db = Database(config.database_path)
    db.initialize()

    dropbox = make_client_from_config(config)
    scanner = Scanner(config, db, dropbox)

    # Scan
    console.print("[blue]Running scan...[/blue]")
    stats = scanner.scan()

    table = Table(title="Scan Results")
    table.add_column("Metric", style="cyan")
    table.add_column("Count", style="green")

    for key, value in stats.items():
        table.add_row(key, str(value))

    console.print(table)
    db.close()


@cli.command('scan-now')
@click.option('--dry-run', is_flag=True, help='Scan without creating jobs')
@click.pass_context
def scan_now(ctx: click.Context, dry_run: bool) -> None:
    """Run a scan immediately."""
    config_path = ctx.obj.get('config_path')
    verbose = ctx.obj.get('verbose', False)

    config = load_config(config_path)
    setup_logging(verbose)
    config.ensure_directories()

    db = Database(config.database_path)
    db.initialize()

    dropbox = make_client_from_config(config)
    scanner = Scanner(config, db, dropbox)

    mode = "[yellow](dry run)[/yellow]" if dry_run else ""
    console.print(f"[blue]Scanning {config.dropbox_root}...[/blue] {mode}")

    stats = scanner.scan(dry_run=dry_run)

    table = Table(title="Scan Results")
    table.add_column("Metric", style="cyan")
    table.add_column("Count", style="green")

    for key, value in stats.items():
        table.add_row(key, str(value))

    console.print(table)
    db.close()


@cli.command()
@click.pass_context
def status(ctx: click.Context) -> None:
    """Show current queue status."""
    config_path = ctx.obj.get('config_path')

    config = load_config(config_path)
    config.ensure_directories()

    db = Database(config.database_path)
    db.initialize()

    stats = db.get_stats()

    table = Table(title="Queue Status")
    table.add_column("State", style="cyan")
    table.add_column("Count", style="green")

    state_counts = stats.get('state_counts', {})
    for state in JobState:
        count = state_counts.get(state.value, 0)
        if count > 0 or state in ACTIVE_STATES:
            table.add_row(state.value, str(count))

    console.print(table)

    # Summary
    total_done = state_counts.get(JobState.DONE.value, 0)
    total_bytes = stats.get('total_bytes_done', 0)
    avg_time = stats.get('avg_transcode_seconds', 0)

    console.print(f"\n[green]Total completed:[/green] {total_done}")
    console.print(f"[green]Total bytes processed:[/green] {total_bytes / (1024**3):.2f} GB")
    console.print(f"[green]Avg transcode time:[/green] {avg_time:.1f}s")

    db.close()


@cli.command('list-queue')
@click.option('--state', type=click.Choice([s.value for s in JobState]),
              help='Filter by state')
@click.option('--limit', default=50, help='Maximum jobs to show')
@click.pass_context
def list_queue(ctx: click.Context, state: str | None, limit: int) -> None:
    """List jobs in the queue."""
    config_path = ctx.obj.get('config_path')

    config = load_config(config_path)
    config.ensure_directories()

    db = Database(config.database_path)
    db.initialize()

    states = {JobState(state)} if state else None
    jobs = db.list_queue(states=states, limit=limit)

    table = Table(title=f"Queue ({len(jobs)} jobs)")
    table.add_column("ID", style="cyan")
    table.add_column("State", style="yellow")
    table.add_column("Path", style="white", max_width=50)
    table.add_column("Size", style="green")
    table.add_column("Retries", style="red")

    for job in jobs:
        size_gb = job.dropbox_size / (1024 ** 3)
        table.add_row(
            str(job.id),
            job.state.value,
            job.dropbox_path,
            f"{size_gb:.2f} GB",
            str(job.retry_count),
        )

    console.print(table)
    db.close()


@cli.command('retry-failed')
@click.pass_context
def retry_failed(ctx: click.Context) -> None:
    """Reset all FAILED jobs to retry."""
    config_path = ctx.obj.get('config_path')

    config = load_config(config_path)
    config.ensure_directories()

    db = Database(config.database_path)
    db.initialize()

    count = db.reset_failed_jobs()
    console.print(f"[green]Reset {count} failed jobs for retry[/green]")

    db.close()


@cli.command()
@click.pass_context
def doctor(ctx: click.Context) -> None:
    """Run health checks."""
    config_path = ctx.obj.get('config_path')

    config = load_config(config_path)
    checker = HealthChecker(config)

    console.print("[blue]Running health checks...[/blue]\n")

    results = checker.run_all_checks()

    table = Table(title="Health Check Results")
    table.add_column("Check", style="cyan")
    table.add_column("Status", style="white")
    table.add_column("Details", style="white")

    all_ok = True
    for name, result in results.items():
        status_icon = "[green]OK[/green]" if result['ok'] else "[red]FAIL[/red]"
        if not result['ok']:
            all_ok = False
        table.add_row(name, status_icon, result['message'])

    console.print(table)

    if all_ok:
        console.print("\n[green]All checks passed![/green]")
    else:
        console.print("\n[red]Some checks failed. Please fix issues before running.[/red]")


@cli.command('dry-run')
@click.argument('dropbox_path')
@click.pass_context
def dry_run(ctx: click.Context, dropbox_path: str) -> None:
    """Preview what would happen for a specific file."""
    config_path = ctx.obj.get('config_path')
    verbose = ctx.obj.get('verbose', False)

    config = load_config(config_path)
    setup_logging(verbose)

    from .utils import get_output_path, is_in_h265_folder

    console.print(f"[blue]Analyzing: {dropbox_path}[/blue]\n")

    # Check path patterns
    layout = config.output_layout.value
    mirror_root = config.output_mirror_root
    console.print("[cyan]Path Analysis:[/cyan]")
    console.print(
        f"  Output path: {get_output_path(dropbox_path, layout, config.dropbox_root, mirror_root)}"
    )
    console.print(f"  In h265 folder: {is_in_h265_folder(dropbox_path, mirror_root)}")

    # Check Dropbox
    if config.has_dropbox_auth():
        dropbox = make_client_from_config(config)
        metadata = dropbox.get_metadata(dropbox_path)

        if metadata:
            console.print(f"\n[cyan]Dropbox Metadata:[/cyan]")
            console.print(f"  Size: {metadata.size / (1024**3):.2f} GB")
            console.print(f"  Rev: {metadata.rev}")
            console.print(f"  Modified: {metadata.server_modified}")

            # Size check
            min_bytes = config.min_size_bytes()
            if metadata.size < min_bytes:
                console.print(f"\n[yellow]Would be SKIPPED: size < {config.min_size_gb} GB[/yellow]")
            else:
                console.print(f"\n[green]Size OK (>= {config.min_size_gb} GB)[/green]")

            # Output exists?
            output_path = get_output_path(
                dropbox_path, layout, config.dropbox_root, mirror_root
            )
            if dropbox.file_exists(output_path):
                console.print(f"[yellow]Output already exists: {output_path}[/yellow]")
        else:
            console.print(f"\n[red]File not found in Dropbox[/red]")
    else:
        console.print("\n[yellow]No Dropbox token configured[/yellow]")

    # Show encoder
    console.print(f"\n[cyan]Encoder Configuration:[/cyan]")
    console.print(f"  Preference: {config.encoder_preference.value}")
    console.print(f"  Profile: {config.profile.value}")
    console.print(f"  CQ Value: {config.cq_value}")
    console.print(get_encoder_info_string(config.ffmpeg_path))


@cli.command('init-config')
@click.argument('path', type=click.Path(), default='config.yaml')
def init_config(path: str) -> None:
    """Create an example configuration file."""
    config_path = Path(path)

    if config_path.exists():
        if not click.confirm(f"{config_path} already exists. Overwrite?"):
            return

    save_example_config(config_path)
    console.print(f"[green]Created example config at: {config_path}[/green]")
    console.print("\nEdit the file and set your DROPBOX_TOKEN environment variable.")


@cli.command()
@click.option('--app-key', default=None, help='Dropbox app key. Defaults to the value in config.yaml or prompts for one.')
@click.option('--no-write', is_flag=True, help='Print the refresh token instead of writing it to config.yaml.')
@click.pass_context
def auth(ctx: click.Context, app_key: str | None, no_write: bool) -> None:
    """
    Obtain a long-lived Dropbox refresh token via PKCE OAuth.

    Run this once. The daemon then refreshes its access token automatically
    and runs unattended for months. Steps:

      1. You provide a Dropbox app key (from https://www.dropbox.com/developers/apps).
      2. This command opens an authorize URL in your browser.
      3. You click "Allow", Dropbox shows an authorization code.
      4. You paste the code back here.
      5. The refresh token is saved into config.yaml.
    """
    import base64
    import hashlib
    import json
    import re
    import secrets
    import urllib.parse
    import urllib.request
    import webbrowser

    config_path_str = ctx.obj.get('config_path')
    config = load_config(config_path_str)

    if app_key is None:
        app_key = config.dropbox_app_key

    if not app_key:
        console.print("[yellow]No Dropbox app key found in config.[/yellow]")
        console.print("Create or open an app at https://www.dropbox.com/developers/apps")
        console.print("Use 'Scoped access' + 'Full Dropbox' permissions including:")
        console.print("  files.content.read, files.content.write,")
        console.print("  files.metadata.read, files.metadata.write")
        app_key = click.prompt('Paste your Dropbox app key', type=str).strip()

    if not app_key:
        console.print("[red]App key is required.[/red]")
        sys.exit(1)

    # Generate PKCE code verifier (43-128 chars) and S256 challenge
    verifier = base64.urlsafe_b64encode(secrets.token_bytes(64)).rstrip(b'=').decode('ascii')
    challenge = base64.urlsafe_b64encode(
        hashlib.sha256(verifier.encode('ascii')).digest()
    ).rstrip(b'=').decode('ascii')

    authorize_url = (
        'https://www.dropbox.com/oauth2/authorize?'
        + urllib.parse.urlencode({
            'client_id': app_key,
            'response_type': 'code',
            'token_access_type': 'offline',
            'code_challenge': challenge,
            'code_challenge_method': 'S256',
        })
    )

    console.print("\n[cyan]Open this URL in your browser:[/cyan]")
    console.print(authorize_url)
    console.print()
    try:
        webbrowser.open(authorize_url)
    except Exception:
        pass

    auth_code = click.prompt('Paste the authorization code shown by Dropbox', type=str).strip()
    if not auth_code:
        console.print("[red]Authorization code is required.[/red]")
        sys.exit(1)

    # Exchange the code for a refresh token (PKCE: no app_secret needed)
    token_url = 'https://api.dropbox.com/oauth2/token'
    body = urllib.parse.urlencode({
        'code': auth_code,
        'grant_type': 'authorization_code',
        'code_verifier': verifier,
        'client_id': app_key,
    }).encode('ascii')

    req = urllib.request.Request(
        token_url,
        data=body,
        headers={'Content-Type': 'application/x-www-form-urlencoded'},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode('utf-8'))
    except urllib.error.HTTPError as e:
        err_body = e.read().decode('utf-8', errors='replace')
        console.print(f"[red]Token exchange failed: HTTP {e.code} {e.reason}[/red]")
        console.print(f"[red]{err_body}[/red]")
        sys.exit(1)
    except Exception as e:
        console.print(f"[red]Token exchange failed: {e}[/red]")
        sys.exit(1)

    refresh_token = payload.get('refresh_token')
    if not refresh_token:
        console.print(f"[red]Dropbox response did not include a refresh_token: {payload}[/red]")
        sys.exit(1)

    console.print("[green]Got refresh token.[/green]")

    if no_write:
        console.print(f"\napp_key:       {app_key}")
        console.print(f"refresh_token: {refresh_token}")
        return

    # Locate the config.yaml to update
    if config_path_str:
        cfg_path = Path(config_path_str)
    else:
        for candidate in [Path('config.yaml'), Path('config.yml')]:
            if candidate.exists():
                cfg_path = candidate
                break
        else:
            cfg_path = Path('config.yaml')

    if cfg_path.exists():
        raw = cfg_path.read_text(encoding='utf-8')
    else:
        raw = ''

    def _set_yaml_key(text: str, key: str, value: str) -> str:
        """Update or insert a top-level scalar key in YAML preserving comments."""
        pattern = re.compile(rf'^{re.escape(key)}\s*:.*$', re.MULTILINE)
        line = f'{key}: "{value}"'
        if pattern.search(text):
            return pattern.sub(line, text, count=1)
        if text and not text.endswith('\n'):
            text += '\n'
        return text + line + '\n'

    raw = _set_yaml_key(raw, 'dropbox_app_key', app_key)
    raw = _set_yaml_key(raw, 'dropbox_refresh_token', refresh_token)
    cfg_path.write_text(raw, encoding='utf-8')

    console.print(f"[green]Saved app_key and refresh_token to {cfg_path}.[/green]")
    console.print("\nThe daemon will now refresh its access token automatically.")
    console.print("Restart it to apply:")
    console.print("  schtasks /End /TN HeavyDropsDaemon")
    console.print("  schtasks /Run /TN HeavyDropsDaemon")


@cli.command('reconvert')
@click.option('--since', default=None,
              help='Only re-do jobs updated after this date. Format: '
                   '"YYYY-MM-DD" or "YYYY-MM-DD HH:MM:SS". '
                   'Default: re-do every DONE job.')
@click.option('--folder', default=None,
              help='Only re-do jobs whose dropbox_path starts with this prefix.')
@click.option('--state', default='DONE',
              type=click.Choice(['DONE', 'FAILED', 'SKIPPED_HEVC',
                                 'SKIPPED_ALREADY_EXISTS', 'SKIPPED_TOO_SMALL']),
              help='Which terminal state to reset back to NEW. Default DONE.')
@click.option('--dry-run', is_flag=True, help='Show what would happen without changing anything.')
@click.pass_context
def reconvert(ctx, since, folder, state, dry_run):
    """
    Reset already-completed jobs back to NEW so they re-download and
    re-transcode. Useful after a code change (e.g. timecode preservation
    in v6.0.20) when you want to redo recent files with the new behavior.

    The H.265 outputs in Dropbox at /<parent>/h265/<name> will be
    OVERWRITTEN on the next upload. The H.264 originals are not touched.
    """
    from datetime import datetime as _dt
    from .database import JobState

    config_path = ctx.obj.get('config_path')
    verbose = ctx.obj.get('verbose', False)
    config = load_config(config_path)
    setup_logging(verbose)
    config.ensure_directories()

    parsed_since = None
    if since:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                parsed_since = _dt.strptime(since, fmt)
                break
            except ValueError:
                continue
        if parsed_since is None:
            console.print(f"[red]Could not parse --since={since!r}. Use YYYY-MM-DD or YYYY-MM-DD HH:MM:SS.[/red]")
            sys.exit(1)

    db = Database(config.database_path); db.initialize()

    target_state = JobState(state)
    matching = db.list_jobs_by_state_since(
        state=target_state,
        since=parsed_since,
        path_prefix=folder,
    )

    if not matching:
        console.print(f"[yellow]No {state} jobs match the filter.[/yellow]")
        return

    table = Table(title=f"Jobs to reset ({state} → NEW)")
    table.add_column("ID", style="cyan", justify="right")
    table.add_column("Updated", style="dim")
    table.add_column("Path", overflow="fold")
    table.add_column("Size", justify="right")
    for job in matching[:50]:
        table.add_row(
            str(job.id),
            job.updated_at.strftime('%Y-%m-%d %H:%M') if job.updated_at else '',
            job.dropbox_path,
            f"{(job.dropbox_size or 0)/(1024**3):.2f} GB",
        )
    console.print(table)
    if len(matching) > 50:
        console.print(f"[dim]... and {len(matching) - 50} more[/dim]")
    console.print(f"\n[blue]Total: {len(matching)} job(s) to reset[/blue]")

    if dry_run:
        console.print("[yellow]Dry run — no changes made.[/yellow]")
        return

    if not click.confirm(f"\nReset these {len(matching)} job(s) back to NEW for reprocessing?"):
        console.print("[yellow]Cancelled.[/yellow]")
        return

    n = db.reset_jobs_to_new(
        state=target_state, since=parsed_since, path_prefix=folder,
    )
    console.print(f"[green]Reset {n} job(s). Next scan picks them up.[/green]")
    console.print("Trigger an immediate scan with the daemon's 'Scan now' button or:")
    console.print("  curl -X POST http://127.0.0.1:9123/api/scan-now")


@cli.command('reorganize-existing')
@click.option(
    '--min-age-days',
    type=int,
    default=None,
    help='Skip folders with any user activity in the last N days. '
         'Default: legacy_reorganize_min_age_days from config.yaml.',
)
@click.option('--dry-run', is_flag=True, help='Show what would happen without changing anything.')
@click.option(
    '--folder',
    default=None,
    help='Only consider this Dropbox subfolder (default: dropbox_root from config).',
)
@click.option(
    '--limit',
    type=int,
    default=None,
    help='Process at most N folders (useful for testing).',
)
@click.pass_context
def reorganize_existing(
    ctx: click.Context,
    min_age_days: int | None,
    dry_run: bool,
    folder: str | None,
    limit: int | None,
) -> None:
    """
    Retroactively apply the legacy reorganization to files already converted.

    Walks the Dropbox tree (or a single --folder), finds every pair of:
        /<parent>/<name>            (presumed H.264 original)
        /<parent>/h265/<name>       (H.265 output, e.g. from v6.0.2)
    where /<parent>/h264/<name> does NOT yet exist, and applies the swap so:
        /<parent>/<name>            -> H.265 (in original's place)
        /<parent>/h264/<name>       -> H.264 backup
        /<parent>/h265/h265 feito.txt updated

    Folders with recent user activity (any file modified within
    --min-age-days days) are SKIPPED so active projects aren't disturbed.
    """
    from .reorganize import find_unreorganized_pairs, is_folder_settled, reorganize_pair
    from .verify import without_alpha

    config_path = ctx.obj.get('config_path')
    verbose = ctx.obj.get('verbose', False)

    config = load_config(config_path)
    setup_logging(verbose)

    if not config.has_dropbox_auth():
        console.print("[red]Error: Dropbox auth not configured. Run `hd auth`.[/red]")
        sys.exit(1)

    threshold = config.legacy_reorganize_min_age_days if min_age_days is None else min_age_days
    root = folder or config.dropbox_root

    console.print(
        f"[blue]Scanning {root} for unreorganized H.264/H.265 pairs...[/blue]"
    )
    console.print(
        f"[blue]Threshold: {threshold} days "
        f"({'always reorganize' if threshold == 0 else f'skip folders with activity in the last {threshold} days'})[/blue]"
    )

    from .dropbox_client import make_client_from_config
    dropbox = make_client_from_config(config)

    if not dropbox.check_connection():
        console.print("[red]Error: Could not connect to Dropbox.[/red]")
        sys.exit(1)

    candidates = find_unreorganized_pairs(dropbox, root)
    if not candidates:
        console.print("[green]No unreorganized pairs found.[/green]")
        return

    console.print(f"[blue]Found {len(candidates)} folder(s) with H.265 outputs to consider.[/blue]\n")

    ready: list = []
    deferred: list = []
    settled_cache: dict = {}

    for cand in candidates:
        activity = is_folder_settled(
            dropbox, cand.parent, threshold,
            dropbox_root=root, cache=settled_cache,
        )
        cand.activity = activity
        if not activity.settled:
            cand.skip_reason = (
                f"active ({activity.days_since_newest:.1f}d "
                f"since last modify, < threshold {threshold}d)"
            )
            deferred.append(cand)
        else:
            ready.append(cand)

    table = Table(title="Reorganize plan")
    table.add_column("Folder", style="cyan", overflow="fold")
    table.add_column("Pairs", justify="right", style="green")
    table.add_column("Status", style="yellow")
    for cand in ready:
        table.add_row(cand.parent, str(len(cand.pairs)), "ready")
    for cand in deferred:
        table.add_row(cand.parent, str(len(cand.pairs)), f"defer: {cand.skip_reason}")
    console.print(table)

    if not ready:
        console.print("[yellow]No folders are settled enough to reorganize. Done.[/yellow]")
        return

    total_pairs = sum(len(c.pairs) for c in ready)
    console.print(
        f"\n[blue]{len(ready)} folder(s), {total_pairs} pair(s) ready to reorganize.[/blue]"
    )

    if dry_run:
        console.print("[yellow]Dry run — no changes made.[/yellow]")
        return

    if limit is not None:
        ready = ready[:limit]
        console.print(f"[yellow]--limit set: processing first {len(ready)} folder(s) only.[/yellow]")

    reorganized = 0
    failed = 0
    for cand in ready:
        console.print(f"\n[cyan]{cand.parent}[/cyan]  ({len(cand.pairs)} pair(s))")
        for pair in without_alpha(dropbox, config.ffprobe_path, cand.pairs):
            try:
                reorganize_pair(
                    dropbox,
                    cand.parent,
                    pair.name,
                    int(pair.original.size or 0),
                    int(pair.h265.size or 0),
                )
                console.print(f"  [green]+[/green] {pair.name}")
                reorganized += 1
            except Exception as e:
                console.print(f"  [red]x[/red] {pair.name}: {e}")
                failed += 1

    console.print()
    console.print(f"[green]Reorganized: {reorganized}[/green]")
    if failed:
        console.print(f"[red]Failed: {failed}[/red]")
    console.print(f"[yellow]Deferred (active folders): {sum(len(c.pairs) for c in deferred)}[/yellow]")


@cli.command('github-auth')
@click.option('--repo', default=None, help='Target repo (owner/name). Default: incidents.github_repo from config.')
@click.option('--token', default=None, help='GitHub PAT. If omitted, prompts for it.')
@click.option('--enable/--no-enable', default=True, help='Set incidents.enabled at the same time.')
@click.pass_context
def github_auth(ctx, repo, token, enable):
    """Configure auto-incident reporting to a GitHub repo.

    Generate a Personal Access Token at https://github.com/settings/tokens
    with the `repo` scope (or fine-grained: Issues read/write on the target
    repo). Pass --token, set GITHUB_TOKEN env var, or be prompted.
    """
    import json
    import re
    import urllib.error
    import urllib.request
    from pathlib import Path

    config_path_str = ctx.obj.get('config_path')
    config = load_config(config_path_str)

    if not token:
        token = os.environ.get("GITHUB_TOKEN", "")
    if not token:
        # Show input so the user can verify before submitting; PATs are not
        # secret in the same way passwords are (revocable, scoped) and
        # hide_input has been the source of repeated paste-incomplete bugs.
        token = click.prompt("Paste your GitHub PAT")
    # Aggressive cleanup: strip whitespace, surrounding quotes, BOM, trailing
    # backslashes that PowerShell sometimes injects on multi-line paste.
    token = (token or "").strip().strip('"').strip("'").strip()
    token = token.lstrip('﻿')
    if not token:
        console.print("[red]A token is required.[/red]")
        sys.exit(1)

    # Sanity-check what we received so paste failures are obvious.
    if len(token) < 20:
        console.print(f"[red]Token looks too short ({len(token)} chars). "
                      f"Fine-grained PATs start with 'github_pat_' and are 80+ chars. "
                      f"Classic tokens start with 'ghp_' and are 40+ chars.[/red]")
        sys.exit(1)
    masked = f"{token[:7]}...{token[-4:]}"
    plausible = (
        token.startswith("github_pat_") or token.startswith("ghp_") or
        token.startswith("gho_") or token.startswith("ghs_")
    )
    console.print(f"[blue]Received token: {masked} ({len(token)} chars){'  [yellow](unfamiliar prefix)[/yellow]' if not plausible else ''}[/blue]")

    target_repo = (repo or config.incidents.github_repo or "").strip()
    if not target_repo or "/" not in target_repo:
        target_repo = click.prompt("Target repo (owner/name)", default="luisimperator/rep01").strip()

    # Try Bearer then token (older "ghp_" classic tokens sometimes only
    # accept the legacy form). Surface the body of the failing call so the
    # operator can see exactly what GitHub said.
    def _try(scheme: str) -> tuple[int, str]:
        req = urllib.request.Request(
            f"https://api.github.com/repos/{target_repo}",
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": f"{scheme} {token}",
                "User-Agent": "heavydrops-transcoder",
                "X-GitHub-Api-Version": "2022-11-28",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                return r.status, r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode("utf-8", errors="replace")
        except Exception as e:
            return 0, str(e)

    status, body = _try("Bearer")
    if status != 200 and "401" in str(status):
        console.print("[yellow]Bearer rejected, trying legacy token scheme...[/yellow]")
        status, body = _try("token")

    if status == 200:
        try:
            data = json.loads(body)
            console.print(f"[green]Token validated for {data.get('full_name')}[/green]")
            if not (data.get("permissions") or {}).get("push", False):
                console.print("[yellow]Note: push permission not detected. If this is a fine-grained PAT, make sure 'Issues: Read and write' is enabled.[/yellow]")
        except json.JSONDecodeError:
            console.print(f"[green]Token accepted (status {status}), but unexpected response body.[/green]")
    elif status == 0:
        console.print(f"[red]Could not reach GitHub: {body}[/red]")
        sys.exit(1)
    else:
        console.print(f"[red]Token validation failed: HTTP {status}[/red]")
        console.print(f"[red]{body}[/red]")
        console.print(
            "\n[yellow]Common causes:[/yellow]\n"
            "  - Token was copied incompletely (re-copy from github.com)\n"
            "  - Token was revoked or expired\n"
            "  - Fine-grained PAT lacks 'Issues' permission on the target repo\n"
            "  - Repository scope on the PAT doesn't include this repo\n"
            "  - You pasted the token NAME instead of the actual secret\n"
        )
        sys.exit(1)

    # Persist to config.yaml using the same regex line-replacement pattern
    # used elsewhere so the user's comments survive.
    if config_path_str:
        cfg_path = Path(config_path_str)
    else:
        cfg_path = Path("config.yaml")

    raw = cfg_path.read_text(encoding="utf-8") if cfg_path.exists() else ""

    def _set_block(text: str) -> str:
        # Insert/replace an `incidents:` block. Simple approach: append a fresh
        # block at the bottom and remove any prior one. Comments inside the
        # block are not preserved but the rest of the file is.
        text = re.sub(r'(?ms)^incidents:\s*\n(?: {2}.*\n)*', '', text)
        if text and not text.endswith("\n"):
            text += "\n"
        block = (
            "incidents:\n"
            f"  enabled: {'true' if enable else 'false'}\n"
            f"  github_repo: {target_repo}\n"
            f"  github_token: \"{token}\"\n"
            f"  throttle_sec: {config.incidents.throttle_sec}\n"
        )
        return text + block

    cfg_path.write_text(_set_block(raw), encoding="utf-8")
    console.print(f"[green]Saved incidents config to {cfg_path}.[/green]")
    console.print("Restart the daemon to pick it up:")
    console.print("  schtasks /End /TN HeavyDropsDaemon")
    console.print("  schtasks /Run /TN HeavyDropsDaemon")


@cli.command('show-encoders')
def show_encoders() -> None:
    """Show available hardware encoders."""
    console.print(get_encoder_info_string())


@cli.command()
@click.option(
    '--install-dir',
    type=click.Path(exists=True, file_okay=False),
    default=None,
    help='Path to the git checkout (default: the package source tree).',
)
@click.pass_context
def update(ctx: click.Context, install_dir: str | None) -> None:
    """
    Apply an available update: git pull + pip install if pyproject changed.

    Does not restart the daemon — the operator (or Task Scheduler) is
    responsible for that. The command prints every git/pip line it runs.
    """
    if install_dir is None:
        # Default to the repository root that contains this source tree
        install_dir = str(Path(__file__).resolve().parents[2])

    console.print(f"[blue]Updating HeavyDrops Transcoder at {install_dir}[/blue]")
    console.print(f"[blue]Installed version: {installed_version()}[/blue]\n")

    try:
        token = load_config(ctx.obj.get('config_path')).github_token() or None
    except Exception:
        token = None  # a broken config must not block the update that may fix it
    rc = apply_update(Path(install_dir), log_fn=console.print, token=token)

    if rc == 0:
        console.print("\n[green]Update applied.[/green] Restart the daemon to load the new code.")
    else:
        console.print(f"\n[red]Update failed with exit code {rc}.[/red]")
        sys.exit(rc)


@cli.command('check-update')
@click.pass_context
def check_update(ctx: click.Context) -> None:
    """Check GitHub for a newer release and print the result."""
    config_path = ctx.obj.get('config_path')
    config = load_config(config_path)
    config.ensure_directories()

    db = Database(config.database_path)
    db.initialize()
    try:
        from .updater import check_for_update
        status = check_for_update(
            db,
            config.updater.github_repo,
            timeout_sec=config.updater.check_timeout_sec,
            token=config.github_token() or None,
        )
    finally:
        db.close()

    console.print(f"Installed: [cyan]{status.current_version}[/cyan]")
    console.print(f"Latest:    [cyan]{status.latest_tag or '(unknown)'}[/cyan]")
    if status.update_available:
        console.print(f"\n[yellow]Update available.[/yellow] Run: [bold]hd update[/bold]")
    elif status.error:
        console.print(f"\n[red]Check failed:[/red] {status.error}")
    else:
        console.print("\n[green]Up to date.[/green]")


@cli.command()
@click.option('--full', is_flag=True, help='Include individual file details (larger output)')
@click.option('--save', 'save_path', type=click.Path(), help='Save inventory to JSON file')
@click.option('--load', 'load_path', type=click.Path(exists=True), help='Load and display existing inventory')
@click.option('--top', default=20, help='Show top N largest files needing transcoding')
@click.option('--speed', default=50.0, help='Processing speed in GB/hour for time estimates')
@click.pass_context
def inventory(
    ctx: click.Context,
    full: bool,
    save_path: str | None,
    load_path: str | None,
    top: int,
    speed: float,
) -> None:
    """
    Scan Dropbox and show complete inventory of transcoding work.

    This performs a full scan via API (no downloads) to map all files
    and show exactly what needs to be transcoded, what's already done,
    and estimates for completion time.

    Examples:

        # Quick scan with summary
        transcoder inventory

        # Full scan with file details, save to JSON
        transcoder inventory --full --save inventory.json

        # Load and display previous inventory
        transcoder inventory --load inventory.json

        # Adjust speed estimate (default 50 GB/hour)
        transcoder inventory --speed 30
    """
    config_path = ctx.obj.get('config_path')
    verbose = ctx.obj.get('verbose', False)

    # Load existing inventory
    if load_path:
        console.print(f"[blue]Loading inventory from {load_path}...[/blue]")
        inv = Inventory.load(Path(load_path))
        console.print(format_inventory_report(inv, gb_per_hour=speed))
        if inv.files and top > 0:
            console.print()
            console.print(format_top_files(inv, FileCategory.NEEDS_TRANSCODING, top))
        return

    # Perform new scan
    config = load_config(config_path)
    setup_logging(verbose)

    if not config.has_dropbox_auth():
        console.print("[red]Error: Dropbox auth not configured. Run `hd auth` or set dropbox_token.[/red]")
        return

    dropbox = make_client_from_config(config)

    if not dropbox.check_connection():
        console.print("[red]Error: Could not connect to Dropbox. Run `hd auth` if your token expired.[/red]")
        return

    scanner = InventoryScanner(config, dropbox)

    # Progress display
    from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("{task.fields[files]} files"),
        console=console,
    ) as progress:
        task = progress.add_task(
            f"[cyan]Scanning {config.dropbox_root}...",
            total=None,
            files=0,
        )

        def update_progress(count: int, path: str) -> None:
            progress.update(task, files=count, description=f"[cyan]Scanning: {path[:50]}...")

        inv = scanner.scan(include_files=full, progress_callback=update_progress)

    # Display report
    console.print()
    console.print(format_inventory_report(inv, gb_per_hour=speed))

    # Show top files if we have file details
    if inv.files and top > 0:
        console.print()
        console.print(format_top_files(inv, FileCategory.NEEDS_TRANSCODING, top))

    # Save if requested
    if save_path:
        inv.save(Path(save_path))
        console.print(f"\n[green]Inventory saved to: {save_path}[/green]")


@cli.command('inventory-diff')
@click.argument('old_inventory', type=click.Path(exists=True))
@click.argument('new_inventory', type=click.Path(exists=True))
def inventory_diff(old_inventory: str, new_inventory: str) -> None:
    """
    Compare two inventory files and show progress.

    This helps track progress over time by comparing two inventory snapshots.
    """
    old_inv = Inventory.load(Path(old_inventory))
    new_inv = Inventory.load(Path(new_inventory))

    old_stats = old_inv.stats
    new_stats = new_inv.stats

    # Calculate differences
    done_diff = new_stats.already_done_count - old_stats.already_done_count
    done_bytes_diff = new_stats.already_done_bytes - old_stats.already_done_bytes
    remaining_diff = new_stats.needs_transcoding_count - old_stats.needs_transcoding_count

    console.print("=" * 60)
    console.print("INVENTORY COMPARISON")
    console.print("=" * 60)
    console.print()
    console.print(f"Old scan: {old_inv.scan_time}")
    console.print(f"New scan: {new_inv.scan_time}")
    console.print()
    console.print("-" * 60)
    console.print("PROGRESS")
    console.print("-" * 60)
    console.print()
    console.print(f"Files completed:     {done_diff:+,} ({done_bytes_diff / (1024**4):+.2f} TB)")
    console.print(f"Files remaining:     {remaining_diff:+,}")
    console.print()
    console.print(f"Old progress:        {old_stats.progress_percent:.1f}%")
    console.print(f"New progress:        {new_stats.progress_percent:.1f}%")
    console.print(f"Progress increase:   {new_stats.progress_percent - old_stats.progress_percent:+.1f}%")
    console.print()
    console.print("=" * 60)


@cli.command('gui')
@click.pass_context
def gui(ctx: click.Context) -> None:
    """
    Open the daemon's status dashboard in the default browser.

    This does not launch the daemon itself — run ``transcoder start`` (or
    let the Task Scheduler do it). The dashboard served at the API's bind
    address is the GUI.
    """
    config_path = ctx.obj.get('config_path')
    config = load_config(config_path)

    host = config.api.bind
    # When the API is bound to 0.0.0.0 (unusual), the dashboard is actually
    # reachable on localhost from the same machine.
    if host in ('', '0.0.0.0'):
        host = '127.0.0.1'
    url = f"http://{host}:{config.api.port}/"

    console.print(f"[blue]Opening dashboard at {url}[/blue]")

    import webbrowser
    opened = webbrowser.open(url, new=2)
    if not opened:
        console.print(
            f"[yellow]Could not launch a browser automatically.[/yellow] "
            f"Open [cyan]{url}[/cyan] manually."
        )


def main() -> None:
    """Main entry point."""
    cli()


def gui_main() -> None:
    """Entry point for `hd-gui`: open the dashboard without parsing CLI args."""
    try:
        config = load_config(None)
    except Exception:  # pragma: no cover — defensive
        config = Config()

    host = config.api.bind
    if host in ('', '0.0.0.0'):
        host = '127.0.0.1'
    url = f"http://{host}:{config.api.port}/"

    import webbrowser
    webbrowser.open(url, new=2)


if __name__ == '__main__':
    main()
