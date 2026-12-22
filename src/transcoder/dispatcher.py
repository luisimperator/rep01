"""
Central job dispatcher.

A single thread reads candidate jobs from the database every few seconds and
fills three bounded queues — one per pipeline stage. Workers consume from these
queues instead of polling the DB themselves, which gives:

- One DB reader instead of N pollers (less SQLite contention)
- Bounded look-ahead per stage (ready jobs sit in memory, not in the DB churn)
- A single source of truth (`active_set`) for "which jobs are already in flight"
  so nothing gets dispatched twice.
"""

from __future__ import annotations

import logging
import threading
import time
from pathlib import Path, PurePosixPath
from queue import Empty, Full, Queue
from typing import TYPE_CHECKING

from .config import path_matches_any
from .database import Database, Job, JobState

if TYPE_CHECKING:
    from .config import Config

logger = logging.getLogger(__name__)


# Which DB states feed which worker queue.
DOWNLOAD_STATES = {JobState.NEW}
TRANSCODE_STATES = {JobState.DOWNLOADED}
UPLOAD_STATES = {JobState.UPLOADING}


def _timestamp(value) -> float:
    if value is None:
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return value.timestamp()
    except Exception:
        return 0.0


def is_render(path: str) -> bool:
    """An editor's export (…/render/…). Exports are redone many times a day
    and nobody edits on their proxy, so in the fast lane they wait for the
    camera files."""
    return any(p in ("render", "renders") for p in path.lower().split("/")[:-1])


def recency_key(job) -> tuple:
    """Fast-lane sort key: camera files before exports, then newest recording
    first, then path.

    Smaller key = earlier in line. Uses the job's real recording date
    (source_modified), falling back to discovery time for old rows.
    """
    when = getattr(job, "source_modified", None) or getattr(job, "created_at", None)
    path = getattr(job, "dropbox_path", "") or ""
    return (is_render(path), -_timestamp(when), path)


class JobQueue(Queue):
    """Bounded FIFO where fast-lane jobs jump ahead of the backlog (v8.4.0).

    Priority jobs are kept as a block at the head, FIFO among themselves;
    everything else queues behind them in arrival order. `priority_count`
    is how many priority jobs are waiting — the dispatcher reads it to
    decide whether a backlog download should yield its slot.
    """

    def __init__(self, maxsize: int = 0, is_priority=None) -> None:
        super().__init__(maxsize)
        self._is_priority = is_priority or (lambda _job: False)
        self.priority_count = 0

    def _put(self, item) -> None:
        if self._is_priority(item):
            # Keep the priority block sorted newest recording first (path as
            # tie-break, so a session's ISOs stay together); stable for equal
            # keys, so same-date files keep arrival order.
            key = recency_key(item)
            idx = self.priority_count
            for i in range(self.priority_count):
                if key < recency_key(self.queue[i]):
                    idx = i
                    break
            self.queue.insert(idx, item)
            self.priority_count += 1
        else:
            self.queue.append(item)

    def priority_head_key(self):
        """recency_key of the next priority job, or None when none waits."""
        with self.mutex:
            if self.priority_count <= 0:
                return None
            return recency_key(self.queue[0])

    def _get(self):
        item = self.queue.popleft()
        if self.priority_count > 0:
            self.priority_count -= 1
        return item

    def get_priority(self, timeout: float):
        """Like get(timeout=...) but only ever returns a priority job.

        Used by the dedicated fast-lane transcoder, which must never pick up
        backlog work. A wake-up meant for a backlog item is passed on to the
        next waiter so regular workers aren't starved of their notify.
        """
        deadline = time.monotonic() + timeout
        with self.not_empty:
            while self.priority_count == 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise Empty
                self.not_empty.wait(remaining)
                if self.priority_count == 0 and self._qsize() > 0:
                    self.not_empty.notify()
            item = self._get()
            self.not_full.notify()
            return item

    def put_overflow(self, item) -> None:
        """Non-blocking put that may exceed maxsize by up to maxsize.

        A fast-lane job must never wait behind a queue that's full of backlog
        work, so it may overshoot the bound — at most doubling it, which keeps
        memory bounded even if a whole folder lands at once.
        """
        with self.not_full:
            if self.maxsize > 0 and self._qsize() >= 2 * self.maxsize:
                raise Full
            self._put(item)
            self.unfinished_tasks += 1
            self.not_empty.notify()


class JobDispatcher(threading.Thread):
    """Owns the in-memory job queues for the three pipeline stages."""

    def __init__(
        self,
        config: Config,
        db: Database,
        stop_event: threading.Event,
    ) -> None:
        super().__init__(name="dispatcher", daemon=True)
        self.config = config
        self.db = db
        self.stop_event = stop_event

        mult = config.dispatcher.queue_multiplier
        is_prio = self._job_is_priority
        self.download_q: JobQueue = JobQueue(
            max(1, config.concurrency.download_workers) * mult, is_prio,
        )
        self.transcode_q: JobQueue = JobQueue(
            max(1, config.concurrency.transcode_workers) * mult, is_prio,
        )
        self.audio_transcode_q: JobQueue = JobQueue(
            max(1, config.concurrency.audio_workers) * mult, is_prio,
        )
        self.upload_q: JobQueue = JobQueue(
            max(1, config.concurrency.upload_workers) * mult, is_prio,
        )

        # Fast lane (v8.4.0): ids of in-flight priority jobs, plus the
        # preemption clock that limits backlog downloads to one yield per
        # cooldown window.
        self._priority_ids: set[int] = set()
        # recency_key of each in-flight priority job, so preemption can let
        # an older fast-lane download yield to a newer recording.
        self._priority_keys: dict[int, tuple] = {}
        self._last_preempt_at: float = float("-inf")

        self._active_lock = threading.Lock()
        self._active_set: set[int] = set()
        # Folder of each in-flight job. Kept for observability (which folders
        # are currently downloading); no longer gates sticky release.
        self._active_folders: dict[int, str] = {}

        # Sticky folder (v6.8.2): when set, the dispatcher only pulls jobs
        # from this folder into the download queue, so every download worker
        # concentrates on finishing one folder first — its Dropbox space then
        # frees sooner. Releases the moment the folder has no more *dispatchable*
        # jobs, WITHOUT waiting for its last in-flight downloads to finish, so
        # idle workers move straight to the next folder (v7.2.0: no more tail
        # idling). The head of the folder-priority sort becomes the new sticky.
        self._sticky_folder: str | None = None

        self.poll_interval = config.dispatcher.poll_interval_sec

        # Pause flag: when set, the dispatcher keeps running but stops refilling
        # queues. Workers drain whatever is already in flight and then idle.
        self._paused = threading.Event()
        # Timed pause: monotonic deadline after which the dispatcher's own
        # loop resumes automatically. None = plain pause (manual resume only).
        self._pause_until: float | None = None
        # When the current pause began (time.time()) and who asked for it.
        self.paused_since: float | None = None
        self.paused_by: str = ""

        # Download pause (v8.7.0): Dropbox downloads stop while encoding and
        # uploads carry on with what is already in staging. Its state is
        # separate from the full pause on purpose: neither one sets, clears or
        # extends the other. The lock keeps the run loop from expiring a
        # deadline the API is replacing at that moment.
        self._download_paused = threading.Event()
        self._download_pause_until: float | None = None
        self._download_pause_lock = threading.Lock()
        self.download_paused_since: float | None = None
        self.download_paused_by: str = ""

        # (job id, rev) of the videos already opened on Dropbox and found worth
        # downloading, so a download that is paused and resumed ten times is
        # not checked ten times.
        self.checked_before_download: set[tuple[int, str]] = set()

        # Convoy mode: when transcode_q is empty AND ≥2 download workers are
        # actively pulling bytes, all 4 workers split the WAN four ways and
        # the transcoder waits ~45 min for any of them to finish. Convoy mode
        # picks one worker as "leader" (first one to ask) and tells the
        # others to PAUSE in the progress callback (letting one chunk through
        # every convoy_keepalive_sec just to keep the HTTP stream alive). The
        # leader gets effectively all the bandwidth and finishes ~4x faster —
        # the transcoder gets fed in ~10 min instead of 45.
        self._convoy_lock = threading.Lock()
        self._download_active: dict[str, int] = {}   # worker_name -> job_id
        self._convoy_leader: str | None = None
        self.convoy_throttle_sec: float = float(
            getattr(config.dispatcher, "convoy_throttle_sec", 5.0)
        )
        self.convoy_keepalive_sec: float = float(
            getattr(config.dispatcher, "convoy_keepalive_sec", 20.0)
        )

        # Per-folder pending bytes, refreshed periodically from folder_census.
        # Used to bias the download queue toward whichever folder still has
        # the largest backlog of H.264 to chew through (folder-drain priority).
        # Empty until the first census run completes.
        self._folder_priority: dict[str, int] = {}
        # Whole inputs found in staging, refreshed with _resumable_job_ids.
        self._complete_inputs: dict[int, tuple[Path, int]] = {}
        self._folder_priority_at: float = 0.0
        self._folder_priority_ttl_sec: float = 60.0

    # ------------------------------------------------------------------ public

    def mark_done(self, job_id: int) -> None:
        """Worker calls this in its `finally:` block to release the slot."""
        with self._active_lock:
            self._active_set.discard(job_id)
            self._active_folders.pop(job_id, None)
            self._priority_ids.discard(job_id)
            self._priority_keys.pop(job_id, None)

    def _job_is_priority(self, job: Job) -> bool:
        priority = getattr(self.config, "priority", None)
        if priority is None:
            return False
        return path_matches_any(job.dropbox_path, list(priority.paths or []))

    def job_is_priority(self, job: Job) -> bool:
        """True when this job belongs to a fast-lane folder."""
        return self._job_is_priority(job)

    def priority_download_waiting(self) -> bool:
        """True while a fast-lane file sits in the download queue."""
        return self.download_q.priority_count > 0

    def downloads_active(self) -> int:
        """Workers pulling bytes right now (not the ones waiting for disk)."""
        with self._convoy_lock:
            return len(self._download_active)

    def should_throttle_for_priority(self, worker_name: str) -> bool:
        """True when this backlog download should pause for a fast-lane one.

        While any priority file is downloading, backlog downloads step back
        (the worker holds them with a keepalive chunk every
        convoy_keepalive_sec) so the priority stream gets the whole link
        instead of a quarter of it.
        """
        priority = getattr(self.config, "priority", None)
        if priority is None or priority.throttle_backlog_downloads is not True:
            return False
        with self._convoy_lock:
            job_id = self._download_active.get(worker_name)
            if job_id is None or job_id in self._priority_ids:
                return False
            return any(j in self._priority_ids for j in self._download_active.values())

    def should_yield_download(self, worker_name: str) -> bool:
        """True when this download should give its slot to the fast lane.

        Called from the DownloadWorker progress callback. Fires when a
        priority job is sitting in the download queue and every downloader
        is busy. Who yields:
          - a backlog download, whenever one is running;
          - otherwise (every slot already on fast-lane files) the download of
            the OLDEST recording, and only if the waiting one is newer — a
            recording made today never waits behind last week's session.
        At most one worker yields per `preempt_cooldown_sec`. The yielding
        worker keeps its partial and requeues the job, then its next
        queue.get() pops the priority job from the head.
        """
        priority = getattr(self.config, "priority", None)
        if priority is None or priority.preempt_downloads is not True:
            return False
        head_key = self.download_q.priority_head_key()
        if head_key is None:
            return False
        workers = max(1, self.config.concurrency.download_workers)
        with self._convoy_lock:
            job_id = self._download_active.get(worker_name)
            if job_id is None:
                return False
            # An idle downloader will pop the priority job by itself — only
            # preempt when every slot is taken.
            if len(self._download_active) < workers:
                return False
            active = list(self._download_active.values())
            backlog_running = any(j not in self._priority_ids for j in active)
            if job_id in self._priority_ids:
                if backlog_running:
                    return False            # backlog yields first
                mine = self._priority_keys.get(job_id)
                if mine is None or not head_key < mine:
                    return False            # waiting file isn't newer
                oldest = max(
                    (self._priority_keys.get(j) for j in active
                     if self._priority_keys.get(j) is not None),
                    default=None,
                )
                if mine != oldest:
                    return False            # only the oldest session yields
            now = time.monotonic()
            if now - self._last_preempt_at < priority.preempt_cooldown_sec:
                return False
            self._last_preempt_at = now
        logger.info(
            "dispatcher: newer fast-lane file waiting and all %d downloaders "
            "busy — %s yields job %s (partial kept, resumes later)",
            workers, worker_name, job_id,
        )
        return True

    def pause(self, duration_sec: float | None = None, by: str = "") -> None:
        """Stop enqueuing new jobs. Workers drain what's already in queues.

        With duration_sec the pause undoes itself: the dispatcher's own loop
        resumes once the deadline passes, so a "pause for 3h" from the
        dashboard can't be forgotten and leave the machine idle for days.
        Timed pauses STACK: while a timed pause is armed, another one
        extends the existing deadline (3h + 3h = 6h) instead of restarting
        the window. On a manual (untimed) pause it arms a fresh deadline
        from now. A plain pause() (no duration) clears any pending deadline
        and stays paused until an explicit resume().
        """
        if duration_sec:
            base = (
                self._pause_until
                if self._paused.is_set() and self._pause_until is not None
                else time.monotonic()
            )
            self._pause_until = base + duration_sec
        else:
            self._pause_until = None
        if not self._paused.is_set():
            self.paused_since = time.time()
        self.paused_by = by or "the daemon"
        self._paused.set()
        left = self.pause_remaining_sec()
        logger.info(
            "PAUSED by %s — %s", self.paused_by,
            f"resumes by itself in {left / 3600:.1f} h" if left
            else "until someone resumes it",
        )

    def resume(self, by: str = "") -> None:
        """Resume enqueueing new jobs."""
        if self._paused.is_set():
            hours = (time.time() - (self.paused_since or time.time())) / 3600
            logger.info("RESUMED by %s after %.1f h paused", by or "the daemon", hours)
        self.paused_since = None
        self.paused_by = ""
        self._pause_until = None
        self._paused.clear()

    def is_paused(self) -> bool:
        return self._paused.is_set()

    def pause_remaining_sec(self) -> float | None:
        """Seconds until a timed pause auto-resumes; None when the pause is
        manual (or the pipeline isn't paused at all)."""
        until = self._pause_until
        if until is None or not self._paused.is_set():
            return None
        return max(0.0, until - time.monotonic())

    def _expire_timed_pause(self) -> None:
        """Auto-resume when a timed pause's deadline has passed."""
        until = self._pause_until
        if until is not None and self._paused.is_set() and time.monotonic() >= until:
            logger.info("dispatcher: timed pause expired — resuming pipeline")
            self.resume()

    # -- download pause ---------------------------------------------------

    def pause_downloads(self, duration_sec: float | None = None, by: str = "") -> None:
        """Stop Dropbox downloads only; encoding and uploads carry on.

        With duration_sec it undoes itself after that long. Unlike pause(),
        calling it again SETS the time left instead of adding to it, so a
        script can repeat "3 hours from now" without piling hours up. Without
        a duration it lasts until resume_downloads().
        """
        with self._download_pause_lock:
            self._download_pause_until = (
                time.monotonic() + duration_sec if duration_sec else None
            )
            if not self._download_paused.is_set():
                self.download_paused_since = time.time()
            self.download_paused_by = by or "the daemon"
            self._download_paused.set()
        logger.info(
            "DOWNLOADS PAUSED by %s — %s; encoding and uploads continue",
            self.download_paused_by,
            f"they resume by themselves in {duration_sec / 3600:.1f} h" if duration_sec
            else "until someone resumes them",
        )

    def resume_downloads(self, by: str = "") -> None:
        """Let downloads run again. Leaves a full pause as it is."""
        with self._download_pause_lock:
            self._clear_download_pause(by or "the daemon")

    def _clear_download_pause(self, by: str) -> None:
        """Caller holds _download_pause_lock."""
        if self._download_paused.is_set():
            hours = (time.time() - (self.download_paused_since or time.time())) / 3600
            logger.info("DOWNLOADS RESUMED by %s after %.1f h paused", by, hours)
        self._download_pause_until = None
        self.download_paused_since = None
        self.download_paused_by = ""
        self._download_paused.clear()

    def is_download_paused(self) -> bool:
        """True while the downloads-only pause is on. Says nothing about the
        full pause: whoever starts or continues a download checks both."""
        return self._download_paused.is_set()

    def download_pause_remaining_sec(self) -> float | None:
        """Seconds until a timed download pause ends; None when it is manual
        or downloads aren't paused."""
        until = self._download_pause_until
        if until is None or not self._download_paused.is_set():
            return None
        return max(0.0, until - time.monotonic())

    def _expire_download_pause(self) -> None:
        """End a timed download pause whose deadline has passed."""
        with self._download_pause_lock:
            until = self._download_pause_until
            if (until is not None and self._download_paused.is_set()
                    and time.monotonic() >= until):
                self._clear_download_pause("its timer")

    # -- convoy mode -----------------------------------------------------

    def register_download_active(self, worker_name: str, job_id: int) -> None:
        """A DownloadWorker is now actively pulling bytes from Dropbox."""
        with self._convoy_lock:
            self._download_active[worker_name] = job_id

    def unregister_download_active(self, worker_name: str) -> None:
        """A DownloadWorker is done (success, failure, or aborted)."""
        with self._convoy_lock:
            self._download_active.pop(worker_name, None)
            if self._convoy_leader == worker_name:
                self._convoy_leader = None

    def should_throttle_download(self, worker_name: str) -> bool:
        """True if this worker is a non-leader during active convoy mode.

        Called from the DownloadWorker progress callback after each chunk.
        Convoy mode activates when ALL of:
          - convoy_throttle_sec > 0
          - transcode_q is empty (no work waiting for transcoder)
          - ≥2 download workers are actively pulling bytes

        First worker to ask becomes leader and runs at full speed; the rest
        pause in the progress callback (see DownloadWorker) so the leader's
        file finishes first and feeds the transcoder. As soon as transcode_q
        has work, convoy clears and everyone runs full-speed.
        """
        if self.convoy_throttle_sec <= 0:
            return False

        # Once the transcoder has work, drop convoy state and let everyone
        # rip — leaders included. Cheap fast path that runs every chunk.
        if self.transcode_q.qsize() > 0:
            if self._convoy_leader is not None:
                with self._convoy_lock:
                    if self._convoy_leader is not None:
                        logger.info(
                            "dispatcher: convoy mode cleared — transcoder fed"
                        )
                        self._convoy_leader = None
            return False

        with self._convoy_lock:
            # Leader must still be a registered active worker; if it
            # finished/failed without unregistering for any reason, drop it
            # so a fresh leader can be elected on the next callback.
            if (
                self._convoy_leader is not None
                and self._convoy_leader not in self._download_active
            ):
                self._convoy_leader = None

            # Need at least two active downloaders for convoy to make sense.
            # With one downloader there's nothing to throttle.
            if len(self._download_active) < 2:
                self._convoy_leader = None
                return False

            # Elect: first asker wins. The user explicitly said "doesn't
            # matter who, just pick any one."
            if self._convoy_leader is None:
                self._convoy_leader = worker_name
                logger.info(
                    "dispatcher: convoy mode engaged — transcode_q empty, %d "
                    "downloaders active; leader=%s, others throttled to "
                    "%.1fs/chunk to free WAN for the leader",
                    len(self._download_active),
                    worker_name,
                    self.convoy_throttle_sec,
                )

            return self._convoy_leader != worker_name

    # ---------------------------------------------------------------- queues

    def queue_for_stage(self, stage: str) -> Queue[Job]:
        """Look up a worker queue by stage name."""
        if stage == "download":
            return self.download_q
        if stage == "transcode":
            return self.transcode_q
        if stage == "audio_transcode":
            return self.audio_transcode_q
        if stage == "upload":
            return self.upload_q
        raise ValueError(f"unknown stage: {stage}")

    def queue_depths(self) -> dict[str, int]:
        """For diagnostics: current depth of each queue."""
        return {
            "download": self.download_q.qsize(),
            "transcode": self.transcode_q.qsize(),
            "audio_transcode": self.audio_transcode_q.qsize(),
            "upload": self.upload_q.qsize(),
            "active": len(self._active_set),
        }

    def sticky_folder(self) -> str | None:
        """Currently sticky folder (the one being drained), or None."""
        with self._active_lock:
            return self._sticky_folder

    # ------------------------------------------------------------------ thread

    def run(self) -> None:
        logger.info(
            "dispatcher started: queues=download(%d)/transcode(%d)/audio(%d)/upload(%d), poll=%.1fs",
            self.download_q.maxsize,
            self.transcode_q.maxsize,
            self.audio_transcode_q.maxsize,
            self.upload_q.maxsize,
            self.poll_interval,
        )
        while not self.stop_event.is_set():
            try:
                self._expire_timed_pause()
                self._expire_download_pause()
                if not self._paused.is_set():
                    self._adopt_downloaded()
                    # Download queue is the entry point — that's where folder
                    # priority matters. Once a job is past download, the
                    # downstream stages process whatever lands their way.
                    # _refill also admits the fast lane and resumable partials,
                    # so skipping it holds back every kind of download.
                    if not self._download_paused.is_set():
                        self._refill(self.download_q, DOWNLOAD_STATES, prioritize_folder=True)
                    # Video jobs only — audio jobs in DOWNLOADED state route
                    # to audio_transcode_q below.
                    self._refill(self.transcode_q, TRANSCODE_STATES, kind="video")
                    self._refill(self.audio_transcode_q, TRANSCODE_STATES, kind="audio")
                    self._refill(self.upload_q, UPLOAD_STATES)
            except Exception:
                logger.exception("dispatcher refill error")

            # Wake up early on stop
            if self.stop_event.wait(self.poll_interval):
                break

        logger.info("dispatcher stopped")

    # ----------------------------------------------------------------- private

    def _refill(
        self,
        q: Queue[Job],
        states: set[JobState],
        kind: str | None = None,
        prioritize_folder: bool = False,
    ) -> None:
        # Restrict to the current watch_folder so stale jobs queued under a
        # previous dropbox_root don't tie up worker slots after the user
        # switches folders.
        watch_root = getattr(self.config, "dropbox_root", None) or None

        # Fast lane first: priority jobs go straight to the head of the
        # queue, even past a full queue, ignoring folder priority and the
        # sticky folder (which they never claim).
        self._admit_priority(q, states, kind, watch_root)
        # Then downloads that already have a partial on disk: finish what was
        # started before starting anything new (v8.5.3).
        if q is self.download_q:
            self._admit_resumable(q, watch_root)

        free = q.maxsize - q.qsize()
        if free <= 0:
            return

        # Over-fetch: dispatchable jobs may already be in flight (active_set).
        # If a kind filter is set we over-fetch more aggressively because the
        # candidate list may contain mostly the wrong kind for this queue.
        # When folder-prioritizing, fetch a wider net so we have room to
        # reorder before truncating to `free`.
        if prioritize_folder:
            fetch_limit = max(free * 8, 500)
        else:
            fetch_limit = free * (4 if kind else 2)
        candidates = self.db.get_dispatchable_jobs(
            states, limit=fetch_limit, path_prefix=watch_root,
        )
        if not candidates:
            return

        if prioritize_folder:
            candidates = self._sort_by_folder_priority(candidates)
            # Sticky folder (v6.8.2): finish draining one folder before
            # starting another. Filter the (already folder-prioritised)
            # candidate list down to the sticky folder; release the sticky
            # when the folder has no candidates AND no jobs in flight.
            candidates = self._apply_sticky_folder(candidates)
            # Anti-starvation: when the transcode queue is empty, push the
            # first reasonably-small job to the front so the transcoder
            # gets fed quickly instead of waiting hours for one of N huge
            # downloads to finish. Folder priority still applies — we only
            # reorder within the already-prioritised list (which, post-
            # sticky-filter, is the current sticky folder's slice).
            if self.transcode_q.qsize() == 0:
                candidates = self._anti_starvation_reorder(candidates)

        sticky_enabled = prioritize_folder and getattr(
            self.config.dispatcher, "sticky_folder_enabled", True
        )
        with self._active_lock:
            for job in candidates:
                if free <= 0:
                    break
                if kind is not None and job.kind != kind:
                    continue
                if job.id in self._active_set:
                    continue
                folder = (
                    str(PurePosixPath(job.dropbox_path).parent)
                    if prioritize_folder else None
                )
                # If sticky is set, never admit a job from another folder.
                # _apply_sticky_folder already pre-filters, but the sticky
                # can also be set MID-LOOP (first admit becomes sticky), so
                # later jobs from other folders in the same batch must be
                # rejected here.
                if sticky_enabled and self._sticky_folder is not None \
                        and folder != self._sticky_folder:
                    continue
                try:
                    q.put_nowait(job)
                except Full:
                    break
                self._active_set.add(job.id)
                if self._job_is_priority(job):
                    self._priority_ids.add(job.id)
                    self._priority_keys[job.id] = recency_key(job)
                if prioritize_folder and folder is not None:
                    self._active_folders[job.id] = folder
                    # First job admitted after a sticky release becomes the
                    # new sticky (head of folder-priority sort wins).
                    if sticky_enabled and self._sticky_folder is None:
                        self._sticky_folder = folder
                        logger.info(
                            "dispatcher: sticky folder set to '%s' "
                            "(draining before switching to next folder)",
                            folder,
                        )
                free -= 1

    # Fast-lane jobs fetched per refill per stage. A whole Podfactory session
    # is a few dozen files; anything beyond this is picked up next poll.
    _PRIORITY_FETCH = 50

    def _admit_priority(
        self,
        q: JobQueue,
        states: set[JobState],
        kind: str | None,
        watch_root: str | None,
    ) -> None:
        priority = getattr(self.config, "priority", None)
        globs = list(priority.paths or []) if priority is not None else []
        if not globs:
            return
        jobs = self.db.get_dispatchable_jobs(
            states, limit=self._PRIORITY_FETCH,
            path_prefix=watch_root, path_globs=globs, newest_first=True,
        )
        if not jobs:
            return
        with self._active_lock:
            for job in jobs:
                if kind is not None and job.kind != kind:
                    continue
                if job.id in self._active_set:
                    continue
                try:
                    q.put_overflow(job)
                except Full:
                    break
                self._active_set.add(job.id)
                self._priority_ids.add(job.id)
                self._priority_keys[job.id] = recency_key(job)
                if q is self.download_q:
                    logger.info(
                        "dispatcher: priority job %s queued ahead of the "
                        "backlog: %s", job.id, job.dropbox_path,
                    )

    # How often the staging folder is re-listed for kept partials.
    _RESUMABLE_TTL_SEC = 30.0

    def _adopt_downloaded(self) -> None:
        """Send files that are already on disk straight to the encoder.

        A restart puts every downloaded-but-not-encoded job back to NEW, at
        the end of the backlog. Their inputs filled the disk, the full disk
        barred the downloads ahead of them, and nothing could move: HEAVY7 had
        1.45 TB of them on 2026-12-22.
        """
        self._resumable_job_ids()
        for job_id, (path, size) in list(self._complete_inputs.items()):
            with self._active_lock:
                if job_id in self._active_set:
                    continue
            job = self.db.get_job(job_id)
            if (job is None or job.state not in DOWNLOAD_STATES
                    or not size or size != int(job.dropbox_size or 0)):
                continue
            self._complete_inputs.pop(job_id, None)
            self.db.update_job_state(
                job_id, JobState.DOWNLOADED, local_input_path=str(path),
            )
            logger.info(
                "dispatcher: job %s is already downloaded (%.2f GB on disk) — "
                "straight to the encoder", job_id, size / (1024 ** 3),
            )

    def _resumable_job_ids(self) -> dict[int, int]:
        """{job_id: partial_bytes} for staging dirs holding a *.partial.
        Also refreshes _complete_inputs, {job_id: (path, bytes)}.

        Partials survive every pause, night window and fast-lane yield. Each
        one is disk space already spent; when the dispatcher kept starting
        NEW files instead, they piled up until free space fell under the disk
        budget's floor and every download stalled for good.
        """
        now = time.monotonic()
        cache = getattr(self, "_resumable_cache", None)
        if cache is not None and now - cache[0] < self._RESUMABLE_TTL_SEC:
            return cache[1]
        found: dict[int, int] = {}
        self._complete_inputs = {}
        staging = getattr(self.config, "local_staging_dir", None)
        try:
            for d in Path(staging).iterdir() if staging else []:
                if not d.is_dir() or not d.name.startswith("job_"):
                    continue
                try:
                    job_id = int(d.name.split("_", 1)[1])
                except (ValueError, IndexError):
                    continue
                for f in d.iterdir():
                    if f.name.endswith(".partial"):
                        found[job_id] = found.get(job_id, 0) + f.stat().st_size
                    elif f.stem == "input":
                        self._complete_inputs[job_id] = (f, f.stat().st_size)
        except OSError:
            pass
        self._resumable_cache = (now, found)
        return found

    def _admit_resumable(self, q: JobQueue, watch_root: str | None) -> None:
        partials = self._resumable_job_ids()
        if not partials:
            return
        free = q.maxsize - q.qsize()
        if free <= 0:
            return
        root = (watch_root or "").rstrip("/")
        jobs = []
        for job_id in partials:
            job = self.db.get_job(job_id)
            if job is None or job.state not in DOWNLOAD_STATES:
                continue
            if root and not (job.dropbox_path == root
                             or job.dropbox_path.startswith(root + "/")):
                continue
            jobs.append(job)
        # Closest to done first: it frees its slot (and, once transcoded and
        # uploaded, its disk space) soonest.
        jobs.sort(key=lambda j: int(j.dropbox_size or 0) - partials.get(j.id, 0))
        with self._active_lock:
            for job in jobs:
                if free <= 0:
                    break
                if job.id in self._active_set:
                    continue
                try:
                    q.put_nowait(job)
                except Full:
                    break
                self._active_set.add(job.id)
                if self._job_is_priority(job):
                    self._priority_ids.add(job.id)
                    self._priority_keys[job.id] = recency_key(job)
                free -= 1
                logger.info(
                    "dispatcher: resuming job %s first — %.2f GB already on disk",
                    job.id, partials.get(job.id, 0) / (1024 ** 3),
                )

    def _apply_sticky_folder(self, sorted_candidates: list[Job]) -> list[Job]:
        """Filter candidates down to the current sticky folder.

        Behavior:
          - Sticky off via config → no-op, return list unchanged.
          - No sticky set → return list unchanged; the dispatch loop will
            adopt the first admitted job's folder as the new sticky.
          - Sticky set and has dispatchable candidates → return only those, so
            all download workers concentrate on finishing that one folder.
          - Sticky set but no dispatchable candidates left in it → release the
            sticky and return the full list so idle workers immediately start
            the next folder. We deliberately do NOT wait for the folder's last
            in-flight downloads to finish: once there is nothing left to *start*
            there, holding workers idle is pure waste. Those in-flight jobs keep
            running and drain on their own.
        """
        if not getattr(self.config.dispatcher, "sticky_folder_enabled", True):
            return sorted_candidates

        with self._active_lock:
            sticky = self._sticky_folder

        if sticky is None:
            return sorted_candidates

        from_sticky = [
            j for j in sorted_candidates
            if str(PurePosixPath(j.dropbox_path).parent) == sticky
        ]
        if from_sticky:
            return from_sticky

        # Nothing left to dispatch from the sticky folder. Release it now —
        # even if a few of its downloads are still finishing — so the next
        # folder takes over immediately instead of idling workers (v7.2.0).
        # The fetch window is wide (>= 500 jobs, folder-priority sorted), so an
        # empty slice means the folder is genuinely drained, not just paged out.
        logger.info(
            "dispatcher: sticky folder '%s' has no more files to start — "
            "releasing now so idle workers begin the next folder",
            sticky,
        )
        with self._active_lock:
            self._sticky_folder = None
        return sorted_candidates

    # Threshold below which a job counts as "small enough to feed the
    # transcoder fast". 20 GB is roughly a 4K 4:2:0 source — downloads
    # in ~5–10 min on a decent uplink, so the transcoder gets work soon.
    _ANTI_STARVATION_SMALL_BYTES = 20 * 1024 ** 3

    def _anti_starvation_reorder(self, jobs: list[Job]) -> list[Job]:
        """Move the first sub-threshold job to the head of the list.

        Called only when the transcode queue is empty. Picks the first
        "small" job in the (already folder-prioritised) candidate list
        and lifts it to position 0, leaving the rest of the order
        intact. This guarantees that the next download admission picks
        something the transcoder can chew on within minutes, even when
        all four download workers would otherwise grab 70+ GB monsters
        from the priority folder.

        If no small job exists in the candidate window, returns the
        list unchanged (folder priority wins by default).
        """
        if not jobs:
            return jobs
        # If the head of the list is already small, no reorder needed.
        first_size = int(jobs[0].dropbox_size or 0)
        if 0 < first_size < self._ANTI_STARVATION_SMALL_BYTES:
            return jobs
        # Otherwise, scan for the first small job further down and lift
        # it to position 0.
        for i in range(1, len(jobs)):
            size = int(jobs[i].dropbox_size or 0)
            if 0 < size < self._ANTI_STARVATION_SMALL_BYTES:
                logger.info(
                    "dispatcher: transcode queue empty — promoting small job "
                    "%s (%.2f GB) ahead of folder priority to feed transcoder",
                    jobs[i].id, size / (1024 ** 3),
                )
                small = jobs.pop(i)
                jobs.insert(0, small)
                return jobs
        return jobs

    def _sort_by_folder_priority(self, jobs: list[Job]) -> list[Job]:
        """Stable sort: largest folder backlog first, then FIFO by created_at.

        Folders with no census data (or zero pending bytes) sink to the end.
        This is best-effort — once a job leaves NEW state the downstream
        stages don't re-prioritize.
        """
        priority = self._get_folder_priority()
        if not priority:
            return jobs  # no census yet → fall back to created_at order

        def key(job: Job) -> tuple:
            parent = str(PurePosixPath(job.dropbox_path).parent)
            # Negate for descending; jobs with no folder-priority entry
            # get 0 → sorted last but still in created_at order among
            # themselves.
            return (-priority.get(parent, 0), job.created_at)

        return sorted(jobs, key=key)

    def _get_folder_priority(self) -> dict[str, int]:
        """Cache folder_census reads — refresh once a minute.

        Census runs at most once a day; refreshing more often than every
        minute is wasted SQLite work. The dispatcher polls every 2s by
        default so even a 60s TTL is well within the cadence.
        """
        now = time.monotonic()
        if (now - self._folder_priority_at) > self._folder_priority_ttl_sec:
            try:
                self._folder_priority = self.db.get_folder_pending_bytes_map()
            except Exception:
                logger.exception("dispatcher: folder priority refresh failed")
                self._folder_priority = {}
            self._folder_priority_at = now
        return self._folder_priority
