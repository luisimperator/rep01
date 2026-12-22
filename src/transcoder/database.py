"""
SQLite database management for job queue and state tracking.

Provides idempotent job management with state transitions and metrics.
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Generator


# Ends the message of a job closed with the video still on Dropbox.
SEEN_BEFORE_DOWNLOAD = " (seen before downloading)"


class JobState(str, Enum):
    """Job state machine states."""
    NEW = "NEW"
    STABLE_WAIT = "STABLE_WAIT"
    DOWNLOADING = "DOWNLOADING"
    DOWNLOADED = "DOWNLOADED"
    PROBING = "PROBING"
    TRANSCODING = "TRANSCODING"
    UPLOADING = "UPLOADING"
    DONE = "DONE"
    SKIPPED_HEVC = "SKIPPED_HEVC"
    SKIPPED_ALREADY_EXISTS = "SKIPPED_ALREADY_EXISTS"
    SKIPPED_TOO_SMALL = "SKIPPED_TOO_SMALL"
    SKIPPED_LOW_BITRATE = "SKIPPED_LOW_BITRATE"
    SKIPPED_EXCLUDED = "SKIPPED_EXCLUDED"
    SKIPPED_CORRUPT = "SKIPPED_CORRUPT"
    SKIPPED_NOT_FOUND = "SKIPPED_NOT_FOUND"
    FAILED = "FAILED"
    RETRY_WAIT = "RETRY_WAIT"


# States that indicate a job is "in progress" and should be recovered on restart
ACTIVE_STATES = {
    JobState.DOWNLOADING,
    JobState.DOWNLOADED,
    JobState.PROBING,
    JobState.TRANSCODING,
    JobState.UPLOADING,
}

# Terminal states that don't need further processing
TERMINAL_STATES = {
    JobState.DONE,
    JobState.SKIPPED_HEVC,
    JobState.SKIPPED_ALREADY_EXISTS,
    JobState.SKIPPED_TOO_SMALL,
    JobState.SKIPPED_LOW_BITRATE,
    JobState.SKIPPED_EXCLUDED,
    JobState.SKIPPED_CORRUPT,
    JobState.SKIPPED_NOT_FOUND,
}

# States that can be retried
RETRYABLE_STATES = {
    JobState.FAILED,
    JobState.RETRY_WAIT,
}


@dataclass
class Job:
    """Represents a transcoding job."""
    id: int
    dropbox_path: str
    dropbox_rev: str
    dropbox_size: int
    output_path: str
    state: JobState
    retry_count: int
    error_message: str | None
    local_input_path: str | None
    local_output_path: str | None
    input_codec: str | None
    output_codec: str | None
    input_duration_sec: float | None
    output_duration_sec: float | None
    input_bitrate_kbps: int | None
    output_bitrate_kbps: int | None
    encoder_used: str | None
    transcode_start: datetime | None
    transcode_end: datetime | None
    created_at: datetime
    updated_at: datetime
    # 'video' (H.264 → H.265 via QSV/NVENC/CPU) or 'audio' (WAV → MP3 via libmp3lame).
    # Lets the dispatcher route into the right worker pool without competing for
    # the same encoder.
    kind: str = "video"
    # When the job last CHANGED state — unlike updated_at, this is immune to
    # the jobs_updated_at trigger and progress writes, so the watchdog can
    # measure true time-in-state. None on rows read mid-migration; callers
    # fall back to updated_at.
    state_changed_at: datetime | None = None
    # Real date of the source recording (client_modified), None on old rows.
    source_modified: datetime | None = None

    @property
    def recorded_at(self) -> datetime:
        """Recording date for fast-lane ordering; discovery time as fallback."""
        return self.source_modified or self.created_at

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Job:
        """Create Job from database row."""
        # row['kind'] is missing on databases predating the audio pipeline; the
        # ALTER TABLE migration backfills it but old in-flight rows might still
        # be NULL until updated.
        try:
            kind = row['kind'] or "video"
        except (IndexError, KeyError):
            kind = "video"
        try:
            state_changed_at = _parse_datetime(row['state_changed_at'])
        except (IndexError, KeyError):
            state_changed_at = None
        try:
            source_modified = _parse_datetime(row['source_modified'])
        except (IndexError, KeyError):
            source_modified = None
        return cls(
            id=row['id'],
            dropbox_path=row['dropbox_path'],
            dropbox_rev=row['dropbox_rev'],
            dropbox_size=row['dropbox_size'],
            output_path=row['output_path'],
            state=JobState(row['state']),
            retry_count=row['retry_count'],
            error_message=row['error_message'],
            local_input_path=row['local_input_path'],
            local_output_path=row['local_output_path'],
            input_codec=row['input_codec'],
            output_codec=row['output_codec'],
            input_duration_sec=row['input_duration_sec'],
            output_duration_sec=row['output_duration_sec'],
            input_bitrate_kbps=row['input_bitrate_kbps'],
            output_bitrate_kbps=row['output_bitrate_kbps'],
            encoder_used=row['encoder_used'],
            transcode_start=_parse_datetime(row['transcode_start']),
            transcode_end=_parse_datetime(row['transcode_end']),
            created_at=_parse_datetime(row['created_at']) or datetime.now(timezone.utc),
            updated_at=_parse_datetime(row['updated_at']) or datetime.now(timezone.utc),
            kind=kind,
            state_changed_at=state_changed_at,
            source_modified=source_modified,
        )


@dataclass
class ScanState:
    """Persisted cursor + progress of the recursive Dropbox scan."""
    dropbox_root: str
    cursor: str | None
    bulk_pass_complete: bool
    bulk_started_at: datetime | None
    bulk_completed_at: datetime | None
    last_delta_at: datetime | None
    entries_seen: int


@dataclass
class StabilityCheck:
    """Represents a file stability check record."""
    id: int
    dropbox_path: str
    check_time: datetime
    size: int
    rev: str
    server_modified: str
    content_hash: str | None


def sql_utc(dt: datetime | None) -> str | None:
    """Format a datetime the way SQLite's datetime('now') does (naive UTC,
    'YYYY-MM-DD HH:MM:SS') so it sorts and compares against created_at."""
    if dt is None:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _parse_datetime(value: str | None) -> datetime | None:
    """Parse ISO format datetime string.

    SQLite's CURRENT_TIMESTAMP / datetime('now') stores naive UTC strings
    ('2026-05-01 10:51:48'). The watchdog compares these against
    datetime.now(timezone.utc), so we attach UTC tzinfo on parse to keep
    every datetime timezone-aware. Without this, watchdog crashes with
    "can't subtract offset-naive and offset-aware datetimes" on every tick.
    """
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _now_iso() -> str:
    """Get current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat()


SCHEMA = """
-- Jobs table: main job queue and state tracking
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dropbox_path TEXT NOT NULL,
    dropbox_rev TEXT NOT NULL,
    dropbox_size INTEGER NOT NULL,
    output_path TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'NEW',
    retry_count INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    local_input_path TEXT,
    local_output_path TEXT,
    input_codec TEXT,
    output_codec TEXT,
    input_duration_sec REAL,
    output_duration_sec REAL,
    input_bitrate_kbps INTEGER,
    output_bitrate_kbps INTEGER,
    encoder_used TEXT,
    transcode_start TEXT,
    transcode_end TEXT,
    kind TEXT NOT NULL DEFAULT 'video',
    -- Real date of the source file (Dropbox client_modified = camera/recorder
    -- time), 'YYYY-MM-DD HH:MM:SS' UTC like created_at. Orders the fast lane
    -- newest recording first; NULL on pre-8.5.0 rows (created_at stands in).
    source_modified TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    -- Timeout clock for the watchdog. The jobs_updated_at trigger refreshes
    -- updated_at on EVERY row update (progress writes, retry bumps, ...), so
    -- updated_at cannot measure how long a job has sat in its current state —
    -- a near-frozen transcode that trickles row updates resets it forever
    -- (the 6-day zombie of v7.9). state_changed_at is written ONLY by state
    -- transitions (update_job_state / recover / reset) and nothing else.
    state_changed_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(dropbox_path, dropbox_rev)
);

-- Index for efficient state queries
CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);
CREATE INDEX IF NOT EXISTS idx_jobs_path ON jobs(dropbox_path);
CREATE INDEX IF NOT EXISTS idx_jobs_updated ON jobs(updated_at);
-- Composite index for the hot dispatch query: get_dispatchable_jobs filters
-- by state IN (...) and orders by created_at ASC every ~2s. Without
-- (state, created_at) SQLite filters on idx_jobs_state then does a separate
-- filesort on created_at each poll; this index serves both in one pass.
CREATE INDEX IF NOT EXISTS idx_jobs_state_created ON jobs(state, created_at);

-- One active row per dropbox_path: blocks duplicate queued/in-progress jobs
-- when the same file is rediscovered between scans.
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_active_path
    ON jobs(dropbox_path)
    WHERE state NOT IN ('DONE','FAILED','SKIPPED_HEVC','SKIPPED_ALREADY_EXISTS','SKIPPED_TOO_SMALL','SKIPPED_LOW_BITRATE','SKIPPED_EXCLUDED','SKIPPED_CORRUPT','SKIPPED_NOT_FOUND');

-- Stability checks table: tracks file stability over time (R2)
CREATE TABLE IF NOT EXISTS stability_checks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dropbox_path TEXT NOT NULL,
    check_time TEXT NOT NULL DEFAULT (datetime('now')),
    size INTEGER NOT NULL,
    rev TEXT NOT NULL,
    server_modified TEXT NOT NULL,
    content_hash TEXT
);

-- Index for stability queries
CREATE INDEX IF NOT EXISTS idx_stability_path ON stability_checks(dropbox_path);
CREATE INDEX IF NOT EXISTS idx_stability_time ON stability_checks(dropbox_path, check_time DESC);

-- Metrics table: aggregated statistics
CREATE TABLE IF NOT EXISTS metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    metric_name TEXT NOT NULL,
    metric_value REAL NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_metrics_name ON metrics(metric_name);

-- Settings table: runtime settings persistence
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Scan cursor persistence (singleton) — see schema.sql for docs.
CREATE TABLE IF NOT EXISTS scan_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    dropbox_root TEXT NOT NULL,
    cursor TEXT,
    bulk_pass_complete INTEGER NOT NULL DEFAULT 0,
    bulk_started_at TEXT,
    bulk_completed_at TEXT,
    last_delta_at TEXT,
    entries_seen INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS feito_cache (
    folder_path TEXT PRIMARY KEY,
    filenames TEXT NOT NULL,
    last_checked TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS disk_reservations (
    job_id INTEGER PRIMARY KEY,
    reserved_bytes INTEGER NOT NULL,
    reserved_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Per-folder rollup written by the daily census walk. Powers the dashboard's
-- reduction-map tree. Each row is one Dropbox folder (POSIX path); counts are
-- broken down by classification bucket (pending = will-be-transcoded, done =
-- already H.265 in some form, ineligible = filtered out by static rules).
CREATE TABLE IF NOT EXISTS folder_census (
    path TEXT PRIMARY KEY,
    pending_count INTEGER NOT NULL DEFAULT 0,
    pending_bytes INTEGER NOT NULL DEFAULT 0,
    done_count INTEGER NOT NULL DEFAULT 0,
    done_bytes INTEGER NOT NULL DEFAULT 0,
    ineligible_count INTEGER NOT NULL DEFAULT 0,
    ineligible_bytes INTEGER NOT NULL DEFAULT 0,
    last_scanned TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Probe-cache filled by the deep-scan worker (and opportunistically by the
-- main pipeline when it probes a file). Lets the next census know real codec
-- without needing to re-download the file. The deep scan reads a few MB from
-- a temporary URL via ffprobe to populate this without a full transfer.
CREATE TABLE IF NOT EXISTS probe_cache (
    path TEXT PRIMARY KEY,
    codec TEXT,
    bitrate_kbps INTEGER,
    pix_fmt TEXT,
    width INTEGER,
    height INTEGER,
    duration_sec REAL,
    probed_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Census run history (one row per attempt). Dashboard reads the latest row
-- to show "last scanned X minutes ago" and totals.
CREATE TABLE IF NOT EXISTS census_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at TEXT,
    folders_scanned INTEGER NOT NULL DEFAULT 0,
    files_classified INTEGER NOT NULL DEFAULT 0,
    pending_total_count INTEGER NOT NULL DEFAULT 0,
    pending_total_bytes INTEGER NOT NULL DEFAULT 0,
    done_total_count INTEGER NOT NULL DEFAULT 0,
    done_total_bytes INTEGER NOT NULL DEFAULT 0,
    ineligible_total_count INTEGER NOT NULL DEFAULT 0,
    ineligible_total_bytes INTEGER NOT NULL DEFAULT 0,
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_folder_census_pending_bytes
    ON folder_census(pending_bytes DESC);

-- Trigger to update updated_at on jobs
CREATE TRIGGER IF NOT EXISTS jobs_updated_at
    AFTER UPDATE ON jobs
    BEGIN
        UPDATE jobs SET updated_at = datetime('now') WHERE id = NEW.id;
    END;
"""


class Database:
    """Thread-safe SQLite database manager for job queue."""

    def __init__(self, db_path: Path | str):
        """
        Initialize database connection.

        Args:
            db_path: Path to SQLite database file.
        """
        self.db_path = Path(db_path)
        self._local = threading.local()
        self._init_lock = threading.Lock()
        self._initialized = False

    def _get_connection(self) -> sqlite3.Connection:
        """Get thread-local database connection."""
        if not hasattr(self._local, 'connection') or self._local.connection is None:
            self._local.connection = sqlite3.connect(
                str(self.db_path),
                check_same_thread=False,
                timeout=30.0,
            )
            self._local.connection.row_factory = sqlite3.Row
            self._local.connection.execute("PRAGMA journal_mode=WAL")
            self._local.connection.execute("PRAGMA busy_timeout=30000")
            self._local.connection.execute("PRAGMA foreign_keys=ON")
        return self._local.connection

    def initialize(self) -> None:
        """Initialize database schema and run idempotent column migrations."""
        with self._init_lock:
            if self._initialized:
                return
            conn = self._get_connection()
            conn.executescript(SCHEMA)
            self._migrate_jobs_table(conn)
            conn.commit()
            self._initialized = True

    def _migrate_jobs_table(self, conn: sqlite3.Connection) -> None:
        """ALTER TABLE … ADD COLUMN for fields that didn't exist in older schemas.

        SQLite ADD COLUMN is non-destructive and cheap. Each column is added
        only if missing so existing v6.0.x databases pick up the new fields
        without losing data.
        """
        cursor = conn.execute("PRAGMA table_info(jobs)")
        existing = {row[1] for row in cursor.fetchall()}
        if 'output_size' not in existing:
            conn.execute("ALTER TABLE jobs ADD COLUMN output_size INTEGER")
        if 'kind' not in existing:
            # Older DBs predate the audio pipeline. Backfill 'video' for every
            # existing row so dispatcher routing is unambiguous.
            conn.execute("ALTER TABLE jobs ADD COLUMN kind TEXT NOT NULL DEFAULT 'video'")
        if 'state_changed_at' not in existing:
            # Watchdog timeout clock (see SCHEMA comment). ADD COLUMN can't
            # take a non-constant default in SQLite, so add then backfill from
            # updated_at — the closest available approximation for old rows.
            # (The backfill UPDATE fires the jobs_updated_at trigger once,
            # refreshing updated_at across existing rows; cosmetic only.)
            conn.execute("ALTER TABLE jobs ADD COLUMN state_changed_at TEXT")
            conn.execute(
                "UPDATE jobs SET state_changed_at = updated_at "
                "WHERE state_changed_at IS NULL"
            )
        if 'source_modified' not in existing:
            # v8.5.0: recording date for fast-lane ordering. Old rows stay
            # NULL — queries COALESCE to created_at.
            conn.execute("ALTER TABLE jobs ADD COLUMN source_modified TEXT")
        # Refresh idx_jobs_active_path so newer SKIPPED_* states (added in
        # later versions like SKIPPED_LOW_BITRATE) are treated as terminal
        # by the unique-active-path constraint. SQLite re-creates indexes
        # cheaply; doing it every startup is harmless and ensures old DBs
        # pick up new terminal states without manual migration.
        conn.execute("DROP INDEX IF EXISTS idx_jobs_active_path")
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_active_path "
            "ON jobs(dropbox_path) "
            "WHERE state NOT IN "
            "('DONE','FAILED','SKIPPED_HEVC','SKIPPED_ALREADY_EXISTS',"
            "'SKIPPED_TOO_SMALL','SKIPPED_LOW_BITRATE','SKIPPED_EXCLUDED',"
            "'SKIPPED_CORRUPT','SKIPPED_NOT_FOUND')"
        )

    @contextmanager
    def transaction(self) -> Generator[sqlite3.Connection, None, None]:
        """Context manager for database transactions."""
        conn = self._get_connection()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    def close(self) -> None:
        """Close thread-local connection."""
        if hasattr(self._local, 'connection') and self._local.connection:
            self._local.connection.close()
            self._local.connection = None

    # =========================================================================
    # Job Operations
    # =========================================================================

    def create_job(
        self,
        dropbox_path: str,
        dropbox_rev: str,
        dropbox_size: int,
        output_path: str,
        state: JobState = JobState.NEW,
        kind: str = "video",
        source_modified: datetime | None = None,
        on_replaced: Callable[[int], None] | None = None,
    ) -> Job | None:
        """
        Create a new job (idempotent by path+rev).

        Only one job per path may be active. When the file was re-exported
        while its old revision still waited in line, that job is switched to
        the new revision (`on_replaced(job_id)` lets the caller drop files
        staged for the old one). Until v8.6.1 the new revision was silently
        lost here, and the old job then parked in STABLE_WAIT for ever.

        `source_modified` is the file's real date (Dropbox client_modified);
        it orders the fast lane newest recording first.

        Returns:
            Created or existing Job, or None if conflict.
        """
        with self.transaction() as conn:
            # Try to insert new job
            try:
                cursor = conn.execute(
                    """
                    INSERT INTO jobs (dropbox_path, dropbox_rev, dropbox_size, output_path, state, kind,
                                      source_modified)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (dropbox_path, dropbox_rev, dropbox_size, output_path, state.value, kind,
                     sql_utc(source_modified)),
                )
                job_id = cursor.lastrowid
            except sqlite3.IntegrityError:
                # Job already exists, fetch it
                cursor = conn.execute(
                    "SELECT * FROM jobs WHERE dropbox_path = ? AND dropbox_rev = ?",
                    (dropbox_path, dropbox_rev),
                )
                row = cursor.fetchone()
                if row is not None:
                    return Job.from_row(row)
                waiting = [JobState.NEW.value, JobState.STABLE_WAIT.value,
                           JobState.RETRY_WAIT.value]
                row = conn.execute(
                    "SELECT id FROM jobs WHERE dropbox_path = ? AND state IN (?, ?, ?) "
                    "ORDER BY id DESC LIMIT 1",
                    (dropbox_path, *waiting),
                ).fetchone()
                if row is None:
                    # Being worked on right now: its revision check parks it
                    # and the scanner's parked-job pass picks it up.
                    return None
                job_id = row['id']
                conn.execute(
                    "UPDATE jobs SET dropbox_rev = ?, dropbox_size = ?, output_path = ?, "
                    "state = ?, kind = ?, source_modified = ?, retry_count = 0, "
                    "error_message = NULL, local_input_path = NULL, "
                    "state_changed_at = datetime('now') WHERE id = ?",
                    (dropbox_rev, dropbox_size, output_path, state.value, kind,
                     sql_utc(source_modified), job_id),
                )
                if on_replaced is not None:
                    on_replaced(job_id)

            # Fetch the created job
            cursor = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
            row = cursor.fetchone()
            return Job.from_row(row) if row else None

    def get_job(self, job_id: int) -> Job | None:
        """Get job by ID."""
        conn = self._get_connection()
        cursor = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
        row = cursor.fetchone()
        return Job.from_row(row) if row else None

    def get_job_by_path(self, dropbox_path: str) -> Job | None:
        """Get most recent job for a Dropbox path."""
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT * FROM jobs WHERE dropbox_path = ? ORDER BY created_at DESC LIMIT 1",
            (dropbox_path,),
        )
        row = cursor.fetchone()
        return Job.from_row(row) if row else None

    def get_jobs_in_folder(self, parent: str) -> list[Job]:
        """Return the latest job for each dropbox_path directly inside `parent`.

        `parent` is a Dropbox folder path (POSIX, no trailing slash). Matches
        files like `<parent>/foo.mp4` but excludes deeper paths like
        `<parent>/sub/foo.mp4` so the result reflects exactly the files the
        user sees in that one folder. Used by the per-folder reorganize gate.
        """
        parent = parent.rstrip('/')
        # LIKE prefix match + excludes any path with a slash in the suffix
        # (i.e., drops grandchildren). instr returns 0 when no slash is found.
        sql = (
            "SELECT * FROM jobs "
            "WHERE dropbox_path LIKE ? || '/%' "
            "  AND instr(substr(dropbox_path, length(?) + 2), '/') = 0 "
            "ORDER BY created_at DESC"
        )
        conn = self._get_connection()
        rows = conn.execute(sql, (parent, parent)).fetchall()
        # Dedupe by dropbox_path (keep the most recent revision only).
        seen: set[str] = set()
        out: list[Job] = []
        for r in rows:
            p = r['dropbox_path']
            if p in seen:
                continue
            seen.add(p)
            out.append(Job.from_row(r))
        return out

    def get_jobs_by_state(self, state: JobState, limit: int = 100) -> list[Job]:
        """Get jobs in a specific state."""
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT * FROM jobs WHERE state = ? ORDER BY created_at ASC LIMIT ?",
            (state.value, limit),
        )
        return [Job.from_row(row) for row in cursor.fetchall()]

    def get_jobs_by_states(self, states: set[JobState], limit: int = 100) -> list[Job]:
        """Get jobs in multiple states."""
        conn = self._get_connection()
        placeholders = ','.join('?' * len(states))
        cursor = conn.execute(
            f"SELECT * FROM jobs WHERE state IN ({placeholders}) ORDER BY created_at ASC LIMIT ?",
            [s.value for s in states] + [limit],
        )
        return [Job.from_row(row) for row in cursor.fetchall()]

    def get_dispatchable_jobs(
        self,
        states: set[JobState],
        limit: int,
        path_prefix: str | None = None,
        path_globs: list[str] | None = None,
        newest_first: bool = False,
    ) -> list[Job]:
        """
        Get jobs eligible for dispatch into a worker queue.

        `newest_first` (fast lane) orders by recording date DESC — the file's
        real date, discovery time for pre-8.5.0 rows — then by path, so the
        LIMIT keeps the newest session and its ISOs stay together.

        `path_globs` (case-insensitive, `*` crosses folders) narrows the pick
        to fast-lane files; it matches exactly what Config.is_priority_path
        accepts.

        Ordered FIFO by created_at to ensure first-discovered files are processed
        first across long-running scans.

        When `path_prefix` is set (e.g. the current `config.dropbox_root`),
        only jobs whose dropbox_path is inside that prefix are returned.
        Lets the dispatcher ignore stale jobs queued under a previous
        watch_folder without touching the DB rows themselves — they stay
        in their state and resume processing if the user ever switches
        back to that watch_folder.
        """
        if not states or limit <= 0:
            return []
        conn = self._get_connection()
        placeholders = ','.join('?' * len(states))
        params: list = [s.value for s in states]
        sql = f"SELECT * FROM jobs WHERE state IN ({placeholders})"
        if path_prefix:
            # Match "<prefix>" exactly or anything under "<prefix>/" so a
            # prefix of "/A" doesn't match "/Alpha". Normalise: trim trailing "/".
            prefix = path_prefix.rstrip('/')
            sql += " AND (dropbox_path = ? OR dropbox_path LIKE ?)"
            params.extend([prefix, prefix + "/%"])
        globs = [g.lower() for g in (path_globs or []) if g]
        if globs:
            sql += " AND (" + " OR ".join(
                "LOWER(dropbox_path) GLOB ?" for _ in globs
            ) + ")"
            params.extend(globs)
        if newest_first:
            # Exports go last (see dispatcher.is_render): the LIMIT must not
            # fill up with them while ISOs wait.
            sql += (" ORDER BY (LOWER(dropbox_path) GLOB '*/render/*'"
                    " OR LOWER(dropbox_path) GLOB '*/renders/*'),"
                    " COALESCE(source_modified, created_at) DESC,"
                    " dropbox_path ASC LIMIT ?")
        else:
            sql += " ORDER BY created_at ASC LIMIT ?"
        params.append(limit)
        cursor = conn.execute(sql, params)
        return [Job.from_row(row) for row in cursor.fetchall()]

    def update_job_state(
        self,
        job_id: int,
        state: JobState,
        error_message: str | None = None,
        **kwargs: Any,
    ) -> bool:
        """
        Update job state and optional fields.

        Args:
            job_id: Job ID to update.
            state: New state.
            error_message: Optional error message.
            **kwargs: Additional fields to update.

        Returns:
            True if job was updated.
        """
        # Every call to this method is a state transition — stamp the
        # watchdog's timeout clock. (Non-transition row updates — progress,
        # retry bumps — go through other methods and leave this untouched.)
        fields = ['state = ?', "state_changed_at = datetime('now')"]
        values: list[Any] = [state.value]

        if error_message is not None:
            fields.append('error_message = ?')
            values.append(error_message)

        # Handle additional fields
        for key, value in kwargs.items():
            if key in (
                'local_input_path', 'local_output_path', 'input_codec', 'output_codec',
                'input_duration_sec', 'output_duration_sec', 'input_bitrate_kbps',
                'output_bitrate_kbps', 'encoder_used', 'transcode_start', 'transcode_end',
                'retry_count', 'dropbox_rev', 'output_size', 'output_path',
            ):
                fields.append(f'{key} = ?')
                if isinstance(value, datetime):
                    values.append(value.isoformat())
                else:
                    values.append(value)

        values.append(job_id)

        with self.transaction() as conn:
            cursor = conn.execute(
                f"UPDATE jobs SET {', '.join(fields)} WHERE id = ?",
                values,
            )
            return cursor.rowcount > 0

    def increment_retry(self, job_id: int, max_retries: int) -> tuple[int, bool]:
        """
        Increment retry count and check if max reached.

        Returns:
            Tuple of (new_retry_count, should_fail_permanently).
        """
        with self.transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET retry_count = retry_count + 1 WHERE id = ?",
                (job_id,),
            )
            if cursor.rowcount == 0:
                return (0, True)

            cursor = conn.execute("SELECT retry_count FROM jobs WHERE id = ?", (job_id,))
            row = cursor.fetchone()
            retry_count = row['retry_count'] if row else 0
            return (retry_count, retry_count >= max_retries)

    def recover_active_jobs(self) -> int:
        """
        Move active jobs to RETRY_WAIT state after restart.

        Returns:
            Number of jobs recovered.
        """
        with self.transaction() as conn:
            placeholders = ','.join('?' * len(ACTIVE_STATES))
            cursor = conn.execute(
                f"UPDATE jobs SET state = ?, state_changed_at = datetime('now') "
                f"WHERE state IN ({placeholders})",
                [JobState.RETRY_WAIT.value] + [s.value for s in ACTIVE_STATES],
            )
            return cursor.rowcount

    def requeue_priority_skips(self, path_globs: list[str]) -> int:
        """Put fast-lane jobs skipped for size/bitrate back in the queue.

        v8.5.0 removed the min-size and low-bitrate floors for fast-lane
        folders (every ISO needs its h265/<name> for the auto-edit timeline).
        Jobs already marked SKIPPED_TOO_SMALL / SKIPPED_LOW_BITRATE there go
        back to NEW — only the newest row per path, and never when that path
        already has another job in flight (the active-path index allows one).
        SKIPPED_HEVC is left alone: HEVC sources are still skipped.
        """
        globs = [g.lower() for g in (path_globs or []) if g]
        if not globs:
            return 0
        glob_sql = " OR ".join("LOWER(j.dropbox_path) GLOB ?" for _ in globs)
        with self.transaction() as conn:
            cursor = conn.execute(
                f"""
                UPDATE jobs SET state = ?, retry_count = 0, error_message = NULL,
                       state_changed_at = datetime('now')
                 WHERE id IN (
                    SELECT j.id FROM jobs j
                     WHERE j.state IN (?, ?)
                       AND ({glob_sql})
                       AND j.id = (SELECT MAX(id) FROM jobs x
                                    WHERE x.dropbox_path = j.dropbox_path)
                       AND NOT EXISTS (
                            SELECT 1 FROM jobs a
                             WHERE a.dropbox_path = j.dropbox_path
                               AND a.id != j.id
                               AND a.state NOT IN ({",".join("?" * (len(TERMINAL_STATES) + 1))}))
                 )
                """,
                [JobState.NEW.value,
                 JobState.SKIPPED_TOO_SMALL.value, JobState.SKIPPED_LOW_BITRATE.value,
                 *globs,
                 # Same set the idx_jobs_active_path index treats as inactive.
                 *[s.value for s in TERMINAL_STATES], JobState.FAILED.value],
            )
            return cursor.rowcount

    def requeue_short_clip_skips(self) -> int:
        """Put back files marked corrupt for reasons that weren't theirs:
        a clip a frame or so short, or ffprobe timing out on a busy machine.

        Until v8.6.0 the output could differ from the source by 1% of its
        duration with no minimum, so clips of a few seconds failed over a
        single frame. Same guards as requeue_priority_skips. Anything requeued
        here passes the current rule, so it can't come back for this reason.
        """
        from .prober import was_never_really_corrupt

        inactive = [s.value for s in TERMINAL_STATES] + [JobState.FAILED.value]
        with self.transaction() as conn:
            rows = conn.execute(
                f"""
                SELECT j.id, j.error_message FROM jobs j
                 WHERE j.state = ?
                   AND (j.error_message LIKE '%Duration mismatch%'
                        OR j.error_message LIKE 'Probe failed: ffprobe timeout%')
                   AND j.id = (SELECT MAX(id) FROM jobs x
                                WHERE x.dropbox_path = j.dropbox_path)
                   AND NOT EXISTS (
                        SELECT 1 FROM jobs a
                         WHERE a.dropbox_path = j.dropbox_path
                           AND a.id != j.id
                           AND a.state NOT IN ({",".join("?" * len(inactive))}))
                """,
                [JobState.SKIPPED_CORRUPT.value, *inactive],
            ).fetchall()
            ids = [r["id"] for r in rows
                   if was_never_really_corrupt(r["error_message"])]
            for job_id in ids:
                conn.execute(
                    "UPDATE jobs SET state = ?, retry_count = 0, error_message = NULL, "
                    "state_changed_at = datetime('now') WHERE id = ?",
                    (JobState.NEW.value, job_id),
                )
            return len(ids)

    def requeue_unretried_audio(self, max_retries: int) -> int:
        """Give audio jobs the retries they never got.

        Until v8.6.0 an audio job went to FAILED on its first error, and FAILED
        jobs are only revived when the queue is empty. They are recognizable by
        a retry count below the limit; a real failure always reaches it.
        """
        inactive = [s.value for s in TERMINAL_STATES] + [JobState.FAILED.value]
        with self.transaction() as conn:
            cursor = conn.execute(
                f"""
                UPDATE jobs SET state = ?, state_changed_at = datetime('now')
                 WHERE id IN (
                    SELECT j.id FROM jobs j
                     WHERE j.state = ? AND j.kind = 'audio' AND j.retry_count < ?
                       AND j.id = (SELECT MAX(id) FROM jobs x
                                    WHERE x.dropbox_path = j.dropbox_path)
                       AND NOT EXISTS (
                            SELECT 1 FROM jobs a
                             WHERE a.dropbox_path = j.dropbox_path
                               AND a.id != j.id
                               AND a.state NOT IN ({",".join("?" * len(inactive))}))
                 )
                """,
                [JobState.RETRY_WAIT.value, JobState.FAILED.value, max_retries, *inactive],
            )
            return cursor.rowcount

    def requeue_revision(
        self,
        job_id: int,
        rev: str,
        size: int,
        source_modified: datetime | None = None,
    ) -> bool:
        """Send a parked or skipped job back to NEW for the file as it is now.

        False when another row already covers that revision; the job is then
        closed as SKIPPED_ALREADY_EXISTS so it stops being looked at.
        """
        with self.transaction() as conn:
            other = conn.execute(
                "SELECT 1 FROM jobs WHERE id != ? AND dropbox_rev = ? AND dropbox_path = "
                "(SELECT dropbox_path FROM jobs WHERE id = ?)",
                (job_id, rev, job_id),
            ).fetchone()
            if other is not None:
                conn.execute(
                    "UPDATE jobs SET state = ?, error_message = ?, "
                    "state_changed_at = datetime('now') WHERE id = ?",
                    (JobState.SKIPPED_ALREADY_EXISTS.value,
                     "a newer job covers this revision", job_id),
                )
                return False
            conn.execute(
                "UPDATE jobs SET state = ?, dropbox_rev = ?, dropbox_size = ?, "
                "source_modified = COALESCE(?, source_modified), retry_count = 0, "
                "error_message = NULL, local_input_path = NULL, "
                "state_changed_at = datetime('now') WHERE id = ?",
                (JobState.NEW.value, rev, size, sql_utc(source_modified), job_id),
            )
            return True

    def unexplained_corrupt_jobs(self, before: str, mark: str) -> list[int]:
        """Ids of "Probe failed" verdicts older than `before` (UTC text) that
        weren't looked at again yet: newest row of each path only, and never
        when the path has a job in flight. Newest files first."""
        inactive = [s.value for s in TERMINAL_STATES] + [JobState.FAILED.value]
        rows = self._get_connection().execute(
            f"""
            SELECT j.id FROM jobs j
             WHERE j.state = ?
               AND j.error_message LIKE 'Probe failed:%'
               AND j.error_message NOT LIKE ? || '%'
               AND COALESCE(j.state_changed_at, j.updated_at, '') <= ?
               AND j.id = (SELECT MAX(id) FROM jobs x
                            WHERE x.dropbox_path = j.dropbox_path)
               AND NOT EXISTS (
                    SELECT 1 FROM jobs a
                     WHERE a.dropbox_path = j.dropbox_path
                       AND a.id != j.id
                       AND a.state NOT IN ({",".join("?" * len(inactive))}))
             ORDER BY j.id DESC
            """,
            [JobState.SKIPPED_CORRUPT.value, mark, before, *inactive],
        ).fetchall()
        return [r['id'] for r in rows]

    def alpha_history(self) -> dict[str, int]:
        """Transparent .mov files converted before v8.6.2 knew better, and how
        many of those took the original's place. Counts only."""
        from .utils import path_is_alpha_mov
        rows = self._get_connection().execute(
            "SELECT dropbox_path, output_path, input_codec FROM jobs "
            "WHERE state = ? AND LOWER(dropbox_path) LIKE '%.mov' "
            "AND (LOWER(dropbox_path) LIKE '%alpha%' "
            "     OR input_codec IN ('prores', 'qtrle', 'cfhd', 'hap', 'dnxhd'))",
            (JobState.DONE.value,),
        ).fetchall()
        out = {"alpha converted": 0, "alpha swapped": 0,
               "other master .mov converted": 0, "other master .mov swapped": 0}
        for r in rows:
            named = path_is_alpha_mov(r['dropbox_path'])
            if not named and r['input_codec'] in (None, '', 'h264'):
                continue
            kind = "alpha" if named else "other master .mov"
            out[f"{kind} converted"] += 1
            out[f"{kind} swapped"] += "/h265/" not in (r['output_path'] or "").lower()
        return out

    def spared_downloads(self) -> dict[str, tuple[int, int]]:
        """Videos with nothing to convert that were found out before the
        download: {kind: (how many, bytes not downloaded)}. Counts only."""
        rows = self._get_connection().execute(
            "SELECT state, COUNT(*) AS n, COALESCE(SUM(dropbox_size), 0) AS bytes "
            "FROM jobs WHERE error_message LIKE '%' || ? GROUP BY state",
            (SEEN_BEFORE_DOWNLOAD,),
        ).fetchall()
        kinds = {JobState.SKIPPED_HEVC.value: "already H.265",
                 JobState.SKIPPED_LOW_BITRATE.value: "low bitrate"}
        return {kinds.get(r["state"], "transparent or image"): (r["n"], r["bytes"]) for r in rows}

    def corrupt_reasons(self) -> dict[str, int]:
        """SKIPPED_CORRUPT jobs by kind of verdict (no names or paths)."""
        rows = self._get_connection().execute(
            """
            SELECT CASE
                     WHEN error_message LIKE '%Duration mismatch%' THEN 'output cut short'
                     WHEN error_message LIKE 'Probe failed: ffprobe timeout%' THEN 'ffprobe timeout'
                     WHEN error_message LIKE 'Rechecked:%' THEN 'confirmed unreadable'
                     WHEN error_message LIKE 'Probe failed:%' THEN 'unreadable file'
                     ELSE 'other' END AS why, COUNT(*) AS n
              FROM jobs WHERE state = ? GROUP BY why ORDER BY n DESC
            """,
            (JobState.SKIPPED_CORRUPT.value,),
        ).fetchall()
        return {r['why']: r['n'] for r in rows}

    def reset_failed_jobs(self, path_prefix: str | None = None) -> int:
        """
        Reset FAILED jobs to RETRY_WAIT.

        When `path_prefix` is set (e.g. the current `config.dropbox_root`),
        only jobs whose dropbox_path is inside that prefix are revived.
        Stale FAILED jobs queued under a previous watch_folder stay FAILED
        so the auto-revive feature (v6.7.8) doesn't keep churning them.

        Returns:
            Number of jobs reset.
        """
        with self.transaction() as conn:
            params: list = [JobState.RETRY_WAIT.value, JobState.FAILED.value]
            sql = (
                "UPDATE jobs SET state = ?, retry_count = 0, "
                "state_changed_at = datetime('now') WHERE state = ?"
            )
            if path_prefix:
                prefix = path_prefix.rstrip('/')
                sql += " AND (dropbox_path = ? OR dropbox_path LIKE ?)"
                params.extend([prefix, prefix + "/%"])
            cursor = conn.execute(sql, params)
            return cursor.rowcount

    def list_jobs_by_state_since(
        self,
        state: "JobState",
        since: datetime | None = None,
        path_prefix: str | None = None,
    ) -> list[Job]:
        """List jobs in `state` whose updated_at >= `since`, optionally
        filtered by dropbox_path prefix. Used by hd reconvert."""
        clauses = ["state = ?"]
        params: list = [state.value]
        if since is not None:
            clauses.append("updated_at >= ?")
            params.append(since.strftime('%Y-%m-%d %H:%M:%S'))
        if path_prefix:
            clauses.append("dropbox_path LIKE ?")
            params.append(path_prefix.rstrip('/') + '/%')
        sql = (
            "SELECT * FROM jobs WHERE " + " AND ".join(clauses)
            + " ORDER BY updated_at DESC"
        )
        conn = self._get_connection()
        cursor = conn.execute(sql, params)
        return [Job.from_row(r) for r in cursor.fetchall()]

    def reset_jobs_to_new(
        self,
        state: "JobState",
        since: datetime | None = None,
        path_prefix: str | None = None,
    ) -> int:
        """Reset matching jobs back to NEW so the dispatcher reprocesses
        them. Clears retry_count and the local_*_path fields so a fresh
        download/transcode/upload cycle runs."""
        clauses = ["state = ?"]
        params: list = [state.value]
        if since is not None:
            clauses.append("updated_at >= ?")
            params.append(since.strftime('%Y-%m-%d %H:%M:%S'))
        if path_prefix:
            clauses.append("dropbox_path LIKE ?")
            params.append(path_prefix.rstrip('/') + '/%')
        sql = (
            "UPDATE jobs SET state = ?, retry_count = 0, "
            "local_input_path = NULL, local_output_path = NULL, "
            "transcode_start = NULL, transcode_end = NULL "
            "WHERE " + " AND ".join(clauses)
        )
        with self.transaction() as conn:
            cursor = conn.execute(
                sql, [JobState.NEW.value] + params,
            )
            return cursor.rowcount

    def check_output_exists(self, output_path: str) -> bool:
        """Check if a DONE job exists for the output path."""
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT 1 FROM jobs WHERE output_path = ? AND state = ? LIMIT 1",
            (output_path, JobState.DONE.value),
        )
        return cursor.fetchone() is not None

    # =========================================================================
    # Stability Check Operations (R2)
    # =========================================================================

    def add_stability_check(
        self,
        dropbox_path: str,
        size: int,
        rev: str,
        server_modified: str,
        content_hash: str | None = None,
    ) -> int:
        """
        Add a stability check record.

        Returns:
            ID of the new record.
        """
        with self.transaction() as conn:
            cursor = conn.execute(
                """
                INSERT INTO stability_checks
                    (dropbox_path, size, rev, server_modified, content_hash)
                VALUES (?, ?, ?, ?, ?)
                """,
                (dropbox_path, size, rev, server_modified, content_hash),
            )
            return cursor.lastrowid or 0

    def get_recent_stability_checks(
        self,
        dropbox_path: str,
        limit: int = 3,
    ) -> list[StabilityCheck]:
        """Get most recent stability checks for a file."""
        conn = self._get_connection()
        cursor = conn.execute(
            """
            SELECT * FROM stability_checks
            WHERE dropbox_path = ?
            ORDER BY check_time DESC
            LIMIT ?
            """,
            (dropbox_path, limit),
        )
        rows = cursor.fetchall()
        return [
            StabilityCheck(
                id=row['id'],
                dropbox_path=row['dropbox_path'],
                check_time=_parse_datetime(row['check_time']) or datetime.now(timezone.utc),
                size=row['size'],
                rev=row['rev'],
                server_modified=row['server_modified'],
                content_hash=row['content_hash'],
            )
            for row in rows
        ]

    def clear_stability_checks(self, dropbox_path: str) -> int:
        """Clear stability checks for a file (when it changes)."""
        with self.transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM stability_checks WHERE dropbox_path = ?",
                (dropbox_path,),
            )
            return cursor.rowcount

    def get_pending_stability_paths(
        self,
        limit: int,
        path_globs: list[str] | None = None,
    ) -> list[str]:
        """Paths with stability checks on record, oldest first sighting first.

        These are files the scanner saw but hasn't turned into a job yet
        (WAITING). In delta mode Dropbox only re-delivers a file when it
        CHANGES, so without an explicit recheck a settled file would sit on
        its first check forever. `path_globs` restricts to fast-lane files.
        """
        if limit <= 0:
            return []
        conn = self._get_connection()
        sql = "SELECT dropbox_path, MIN(check_time) AS first_seen FROM stability_checks"
        params: list = []
        globs = [g.lower() for g in (path_globs or []) if g]
        if globs:
            sql += " WHERE " + " OR ".join(
                "LOWER(dropbox_path) GLOB ?" for _ in globs
            )
            params.extend(globs)
        sql += " GROUP BY dropbox_path ORDER BY first_seen ASC LIMIT ?"
        params.append(limit)
        return [row['dropbox_path'] for row in conn.execute(sql, params).fetchall()]

    def cleanup_old_stability_checks(self, days: int = 7) -> int:
        """Remove old stability checks."""
        with self.transaction() as conn:
            cursor = conn.execute(
                """
                DELETE FROM stability_checks
                WHERE check_time < datetime('now', ? || ' days')
                """,
                (-days,),
            )
            return cursor.rowcount

    # =========================================================================
    # Metrics Operations
    # =========================================================================

    def record_metric(self, name: str, value: float) -> None:
        """Record a metric value."""
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO metrics (metric_name, metric_value) VALUES (?, ?)",
                (name, value),
            )

    def get_stats(self) -> dict[str, Any]:
        """Get aggregated statistics."""
        conn = self._get_connection()

        # Job counts by state
        cursor = conn.execute(
            "SELECT state, COUNT(*) as count FROM jobs GROUP BY state"
        )
        state_counts = {row['state']: row['count'] for row in cursor.fetchall()}

        # Total bytes processed
        cursor = conn.execute(
            "SELECT SUM(dropbox_size) as total FROM jobs WHERE state = ?",
            (JobState.DONE.value,),
        )
        row = cursor.fetchone()
        total_bytes_done = row['total'] if row and row['total'] else 0

        # Average transcode time
        cursor = conn.execute(
            """
            SELECT AVG(
                julianday(transcode_end) - julianday(transcode_start)
            ) * 86400 as avg_seconds
            FROM jobs
            WHERE state = ? AND transcode_start IS NOT NULL AND transcode_end IS NOT NULL
            """,
            (JobState.DONE.value,),
        )
        row = cursor.fetchone()
        avg_transcode_sec = row['avg_seconds'] if row and row['avg_seconds'] else 0

        return {
            'state_counts': state_counts,
            'total_bytes_done': total_bytes_done,
            'avg_transcode_seconds': avg_transcode_sec,
            'total_jobs': sum(state_counts.values()),
        }

    def get_savings_stats(
        self,
        since: datetime | None = None,
        path_prefix: str | None = None,
    ) -> dict:
        """Aggregate input/output bytes and reduction over completed jobs.

        Pass ``since`` (UTC) to scope to recent activity (e.g. today). When
        ``since`` is None, returns all-time totals. ``path_prefix`` filters
        to jobs under that Dropbox folder — used by the reduction
        projection so switching the watch folder naturally restarts the
        progress baseline (jobs from other roots don't pollute the math).
        Only DONE jobs with a non-null output_size contribute (older v6.0.x
        rows lacking the column are excluded automatically).
        """
        conn = self._get_connection()
        where = "state = ? AND output_size IS NOT NULL"
        params: list = [JobState.DONE.value]
        if since is not None:
            where += " AND updated_at >= ?"
            params.append(since.strftime('%Y-%m-%d %H:%M:%S'))
        if path_prefix:
            where += " AND dropbox_path LIKE ?"
            params.append(path_prefix.rstrip('/') + '/%')

        cursor = conn.execute(
            f"""
            SELECT
                COUNT(*) AS jobs,
                COALESCE(SUM(dropbox_size), 0) AS input_bytes,
                COALESCE(SUM(output_size), 0) AS output_bytes,
                COALESCE(SUM(dropbox_size - output_size), 0) AS bytes_saved,
                COALESCE(SUM(input_duration_sec), 0) AS video_seconds,
                COALESCE(
                    SUM(julianday(transcode_end) - julianday(transcode_start)) * 86400,
                    0
                ) AS transcode_seconds
            FROM jobs
            WHERE {where}
            """,
            params,
        )
        row = cursor.fetchone()
        input_bytes = row['input_bytes'] or 0
        output_bytes = row['output_bytes'] or 0
        reduction = (1 - output_bytes / input_bytes) * 100 if input_bytes else 0.0
        return {
            'jobs': row['jobs'] or 0,
            'input_bytes': input_bytes,
            'output_bytes': output_bytes,
            'bytes_saved': row['bytes_saved'] or 0,
            'avg_reduction_pct': round(reduction, 1),
            'video_seconds': row['video_seconds'] or 0,
            'transcode_seconds': row['transcode_seconds'] or 0,
        }

    def get_earliest_done_at(self, path_prefix: str | None = None) -> datetime | None:
        """Return the timestamp of the earliest DONE job (under `path_prefix`).

        Used by the reduction projection as the "started" anchor of the
        progress timeline. None when no jobs have completed yet under the
        current watch folder — projection then falls back to "started today".
        """
        conn = self._get_connection()
        sql = "SELECT MIN(updated_at) AS earliest FROM jobs WHERE state = ?"
        params: list = [JobState.DONE.value]
        if path_prefix:
            sql += " AND dropbox_path LIKE ?"
            params.append(path_prefix.rstrip('/') + '/%')
        row = conn.execute(sql, params).fetchone()
        return _parse_datetime(row['earliest']) if row and row['earliest'] else None

    # =========================================================================
    # Settings Operations
    # =========================================================================

    def get_setting(self, key: str, default: str | None = None) -> str | None:
        """Get a setting value."""
        conn = self._get_connection()
        cursor = conn.execute("SELECT value FROM settings WHERE key = ?", (key,))
        row = cursor.fetchone()
        return row['value'] if row else default

    def set_setting(self, key: str, value: str) -> None:
        """Set a setting value."""
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO settings (key, value, updated_at)
                VALUES (?, ?, datetime('now'))
                ON CONFLICT(key) DO UPDATE SET value = ?, updated_at = datetime('now')
                """,
                (key, value, value),
            )

    # =========================================================================
    # Scan State (cursor persistence for incremental Dropbox scans)
    # =========================================================================

    def get_scan_state(self, dropbox_root: str) -> ScanState:
        """
        Fetch the singleton scan-state row, creating it on first access.

        If the configured dropbox_root changed, the cursor is invalidated
        (different root = different cursor namespace in Dropbox).
        """
        conn = self._get_connection()
        cursor = conn.execute("SELECT * FROM scan_state WHERE id = 1")
        row = cursor.fetchone()

        if row is None:
            with self.transaction() as txn:
                txn.execute(
                    "INSERT INTO scan_state (id, dropbox_root) VALUES (1, ?)",
                    (dropbox_root,),
                )
            return ScanState(
                dropbox_root=dropbox_root,
                cursor=None,
                bulk_pass_complete=False,
                bulk_started_at=None,
                bulk_completed_at=None,
                last_delta_at=None,
                entries_seen=0,
            )

        if row['dropbox_root'] != dropbox_root:
            # Root changed — drop the cursor so we rescan under the new root
            with self.transaction() as txn:
                txn.execute(
                    """
                    UPDATE scan_state
                       SET dropbox_root = ?,
                           cursor = NULL,
                           bulk_pass_complete = 0,
                           bulk_started_at = NULL,
                           bulk_completed_at = NULL,
                           last_delta_at = NULL,
                           entries_seen = 0,
                           updated_at = datetime('now')
                     WHERE id = 1
                    """,
                    (dropbox_root,),
                )
            return ScanState(
                dropbox_root=dropbox_root,
                cursor=None,
                bulk_pass_complete=False,
                bulk_started_at=None,
                bulk_completed_at=None,
                last_delta_at=None,
                entries_seen=0,
            )

        return ScanState(
            dropbox_root=row['dropbox_root'],
            cursor=row['cursor'],
            bulk_pass_complete=bool(row['bulk_pass_complete']),
            bulk_started_at=_parse_datetime(row['bulk_started_at']),
            bulk_completed_at=_parse_datetime(row['bulk_completed_at']),
            last_delta_at=_parse_datetime(row['last_delta_at']),
            entries_seen=row['entries_seen'] or 0,
        )

    def save_scan_cursor(self, cursor: str, entries_seen: int) -> None:
        """Persist the Dropbox list_folder cursor after a page of results."""
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE scan_state
                   SET cursor = ?,
                       entries_seen = ?,
                       updated_at = datetime('now')
                 WHERE id = 1
                """,
                (cursor, entries_seen),
            )

    def mark_bulk_started(self) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE scan_state
                   SET bulk_started_at = COALESCE(bulk_started_at, datetime('now')),
                       updated_at = datetime('now')
                 WHERE id = 1
                """
            )

    def mark_bulk_complete(self) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE scan_state
                   SET bulk_pass_complete = 1,
                       bulk_completed_at = datetime('now'),
                       updated_at = datetime('now')
                 WHERE id = 1
                """
            )

    def mark_delta_pass(self) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE scan_state
                   SET last_delta_at = datetime('now'),
                       updated_at = datetime('now')
                 WHERE id = 1
                """
            )

    # =========================================================================
    # feito.txt cache (avoid re-reading logs on every scan)
    # =========================================================================

    def get_feito_cache(
        self,
        folder_path: str,
        ttl_sec: int,
    ) -> set[str] | None:
        """
        Return the cached filenames set if present and not expired, else None.
        """
        conn = self._get_connection()
        cursor = conn.execute(
            """
            SELECT filenames, last_checked
              FROM feito_cache
             WHERE folder_path = ?
               AND last_checked > datetime('now', ? || ' seconds')
            """,
            (folder_path, -ttl_sec),
        )
        row = cursor.fetchone()
        if row is None:
            return None
        return set(filter(None, (row['filenames'] or '').split('\n')))

    def put_feito_cache(self, folder_path: str, filenames: set[str]) -> None:
        joined = '\n'.join(sorted(filenames))
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO feito_cache (folder_path, filenames, last_checked)
                VALUES (?, ?, datetime('now'))
                ON CONFLICT(folder_path) DO UPDATE
                    SET filenames = excluded.filenames,
                        last_checked = datetime('now')
                """,
                (folder_path, joined),
            )

    def invalidate_feito_cache(self, folder_path: str) -> None:
        with self.transaction() as conn:
            conn.execute(
                "DELETE FROM feito_cache WHERE folder_path = ?",
                (folder_path,),
            )

    # =========================================================================
    # Disk reservations (staging-dir budget)
    # =========================================================================

    def reserve_disk(self, job_id: int, size_bytes: int) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO disk_reservations (job_id, reserved_bytes)
                VALUES (?, ?)
                ON CONFLICT(job_id) DO UPDATE SET reserved_bytes = excluded.reserved_bytes,
                                                   reserved_at = datetime('now')
                """,
                (job_id, size_bytes),
            )

    def release_disk(self, job_id: int) -> None:
        with self.transaction() as conn:
            conn.execute(
                "DELETE FROM disk_reservations WHERE job_id = ?",
                (job_id,),
            )

    def total_reserved_bytes(self) -> int:
        conn = self._get_connection()
        cursor = conn.execute("SELECT COALESCE(SUM(reserved_bytes), 0) AS s FROM disk_reservations")
        row = cursor.fetchone()
        return int(row['s']) if row else 0

    def prune_stale_disk_reservations(self, active_states: set[JobState]) -> int:
        """
        Drop reservations whose jobs are no longer in an active state.
        Called at startup after recover_active_jobs.
        """
        conn = self._get_connection()
        placeholders = ','.join('?' * len(active_states))
        with self.transaction() as txn:
            cursor = txn.execute(
                f"""
                DELETE FROM disk_reservations
                 WHERE job_id NOT IN (
                     SELECT id FROM jobs WHERE state IN ({placeholders})
                 )
                """,
                [s.value for s in active_states],
            )
            return cursor.rowcount

    # =========================================================================
    # Queue Operations
    # =========================================================================

    def list_queue(
        self,
        states: set[JobState] | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Job]:
        """List jobs in queue with optional state filter."""
        conn = self._get_connection()

        if states:
            placeholders = ','.join('?' * len(states))
            cursor = conn.execute(
                f"""
                SELECT * FROM jobs
                WHERE state IN ({placeholders})
                ORDER BY created_at DESC
                LIMIT ? OFFSET ?
                """,
                [s.value for s in states] + [limit, offset],
            )
        else:
            cursor = conn.execute(
                "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (limit, offset),
            )

        return [Job.from_row(row) for row in cursor.fetchall()]

    def get_savings_stats_buckets(self) -> dict:
        """Reduction ratio segmented by input bitrate band.

        Bitrate is the only resolution proxy we already store on every
        completed job (probing didn't always persist width/height into the
        jobs table). Buckets:

          - low      : < 8 Mbps   (1080p web, low-bitrate camera)
          - mid      : 8–25 Mbps (1080p high / 4K low)
          - high     : 25–60 Mbps (4K standard / cinema proxy)
          - veryhigh : >= 60 Mbps  (4K10b/8K masters, RED, ProRes)

        Returns {bucket: {jobs, input_bytes, output_bytes, avg_reduction_pct}}.
        Buckets with fewer than 5 jobs are returned but the caller should
        treat their ratios as low-confidence.
        """
        conn = self._get_connection()
        cursor = conn.execute(
            f"""
            SELECT
                CASE
                    WHEN input_bitrate_kbps IS NULL OR input_bitrate_kbps <= 0 THEN 'unknown'
                    WHEN input_bitrate_kbps < 8000  THEN 'low'
                    WHEN input_bitrate_kbps < 25000 THEN 'mid'
                    WHEN input_bitrate_kbps < 60000 THEN 'high'
                    ELSE 'veryhigh'
                END AS bucket,
                COUNT(*) AS jobs,
                COALESCE(SUM(dropbox_size), 0) AS input_bytes,
                COALESCE(SUM(output_size), 0) AS output_bytes
            FROM jobs
            WHERE state = ? AND output_size IS NOT NULL
            GROUP BY bucket
            """,
            (JobState.DONE.value,),
        )
        out: dict[str, dict] = {}
        for row in cursor.fetchall():
            ib = int(row['input_bytes']) or 0
            ob = int(row['output_bytes']) or 0
            ratio = (1 - ob / ib) * 100 if ib > 0 else 0.0
            out[row['bucket']] = {
                'jobs': int(row['jobs']),
                'input_bytes': ib,
                'output_bytes': ob,
                'avg_reduction_pct': round(ratio, 1),
            }
        return out

    def count_jobs(
        self,
        state: JobState | None = None,
        path_prefix: str | None = None,
    ) -> int:
        """Count jobs, optionally filtered by state and/or watch_folder prefix."""
        conn = self._get_connection()
        clauses: list[str] = []
        params: list = []
        if state:
            clauses.append("state = ?")
            params.append(state.value)
        if path_prefix:
            prefix = path_prefix.rstrip('/')
            clauses.append("(dropbox_path = ? OR dropbox_path LIKE ?)")
            params.extend([prefix, prefix + "/%"])
        sql = "SELECT COUNT(*) as count FROM jobs"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        cursor = conn.execute(sql, params)
        row = cursor.fetchone()
        return row['count'] if row else 0

    # =========================================================================
    # Folder census (reduction-map snapshot)
    # =========================================================================

    def replace_folder_census(self, rows: list[dict]) -> None:
        """Atomically replace all per-folder census rows.

        Wipe + bulk-insert under a single transaction so the dashboard never
        observes a half-written tree. `rows` items must carry: path,
        pending_count, pending_bytes, done_count, done_bytes,
        ineligible_count, ineligible_bytes.
        """
        with self.transaction() as conn:
            conn.execute("DELETE FROM folder_census")
            if rows:
                conn.executemany(
                    """
                    INSERT INTO folder_census
                        (path, pending_count, pending_bytes,
                         done_count, done_bytes,
                         ineligible_count, ineligible_bytes,
                         last_scanned)
                    VALUES (?, ?, ?, ?, ?, ?, ?, datetime('now'))
                    """,
                    [
                        (
                            r["path"],
                            int(r.get("pending_count", 0)),
                            int(r.get("pending_bytes", 0)),
                            int(r.get("done_count", 0)),
                            int(r.get("done_bytes", 0)),
                            int(r.get("ineligible_count", 0)),
                            int(r.get("ineligible_bytes", 0)),
                        )
                        for r in rows
                    ],
                )

    def get_folder_census(self) -> list[dict]:
        """Return all folder_census rows, sorted by path."""
        conn = self._get_connection()
        cursor = conn.execute(
            """
            SELECT path, pending_count, pending_bytes,
                   done_count, done_bytes,
                   ineligible_count, ineligible_bytes,
                   last_scanned
              FROM folder_census
             ORDER BY path
            """
        )
        return [dict(row) for row in cursor.fetchall()]

    def get_folder_census_totals(self, root: str | None = None) -> dict:
        """Sum folder_census rows under `root` (or whole table when None / '/').

        Used by the reduction projection so totals reflect the CURRENT
        watch folder. When the operator switches dropbox_root mid-stream
        and the next census hasn't run yet, the rows in folder_census
        still start with the old root — filtering by current root then
        returns zeros, which is the honest answer ("we don't know yet").
        """
        conn = self._get_connection()
        root = (root or "").rstrip("/")
        if not root or root == "/":
            cursor = conn.execute(
                "SELECT COALESCE(SUM(pending_count),0) AS pc, "
                "COALESCE(SUM(pending_bytes),0) AS pb, "
                "COALESCE(SUM(done_count),0) AS dc, "
                "COALESCE(SUM(done_bytes),0) AS db, "
                "COALESCE(SUM(ineligible_count),0) AS ic, "
                "COALESCE(SUM(ineligible_bytes),0) AS ib, "
                "COUNT(*) AS rows "
                "FROM folder_census"
            )
        else:
            cursor = conn.execute(
                "SELECT COALESCE(SUM(pending_count),0) AS pc, "
                "COALESCE(SUM(pending_bytes),0) AS pb, "
                "COALESCE(SUM(done_count),0) AS dc, "
                "COALESCE(SUM(done_bytes),0) AS db, "
                "COALESCE(SUM(ineligible_count),0) AS ic, "
                "COALESCE(SUM(ineligible_bytes),0) AS ib, "
                "COUNT(*) AS rows "
                "FROM folder_census WHERE path = ? OR path LIKE ? || '/%'",
                (root, root),
            )
        row = cursor.fetchone()
        return {
            "pending_count": int(row["pc"]),
            "pending_bytes": int(row["pb"]),
            "done_count": int(row["dc"]),
            "done_bytes": int(row["db"]),
            "ineligible_count": int(row["ic"]),
            "ineligible_bytes": int(row["ib"]),
            "matching_rows": int(row["rows"]),
        }

    def get_folder_pending_bytes_map(self) -> dict[str, int]:
        """Return {folder_path: pending_bytes} for fast in-memory priority sort.

        Used by the dispatcher to bias the download queue toward whichever
        folder still has the most H.264 to chew through (largest-first folder
        drain). Empty dict before the first census run.
        """
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT path, pending_bytes FROM folder_census WHERE pending_bytes > 0"
        )
        return {row["path"]: int(row["pending_bytes"]) for row in cursor.fetchall()}

    # ----- census run history -----

    def census_run_started(self) -> int:
        """Insert a new in-flight census_runs row. Returns the new row id."""
        with self.transaction() as conn:
            cursor = conn.execute(
                "INSERT INTO census_runs (started_at) VALUES (datetime('now'))"
            )
            return cursor.lastrowid or 0

    def census_run_finished(
        self,
        run_id: int,
        folders_scanned: int,
        files_classified: int,
        totals: dict,
        error: str | None = None,
    ) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE census_runs SET
                    finished_at = datetime('now'),
                    folders_scanned = ?,
                    files_classified = ?,
                    pending_total_count = ?,
                    pending_total_bytes = ?,
                    done_total_count = ?,
                    done_total_bytes = ?,
                    ineligible_total_count = ?,
                    ineligible_total_bytes = ?,
                    error = ?
                 WHERE id = ?
                """,
                (
                    folders_scanned,
                    files_classified,
                    int(totals.get("pending_count", 0)),
                    int(totals.get("pending_bytes", 0)),
                    int(totals.get("done_count", 0)),
                    int(totals.get("done_bytes", 0)),
                    int(totals.get("ineligible_count", 0)),
                    int(totals.get("ineligible_bytes", 0)),
                    error,
                    run_id,
                ),
            )

    def get_last_census_run(self) -> dict | None:
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT * FROM census_runs ORDER BY id DESC LIMIT 1"
        )
        row = cursor.fetchone()
        return dict(row) if row else None

    # =========================================================================
    # Probe cache (header-only ffprobe results from deep scan)
    # =========================================================================

    def get_probe_cache(self, path: str) -> dict | None:
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT * FROM probe_cache WHERE path = ?",
            (path,),
        )
        row = cursor.fetchone()
        return dict(row) if row else None

    def get_probe_cache_codecs(self) -> dict[str, str]:
        """Return {path: codec_lower} for every cached probe with a codec.

        The census uses this to classify files we've already inspected
        (e.g. via deep scan) as done/ineligible without re-probing.
        """
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT path, codec FROM probe_cache WHERE codec IS NOT NULL"
        )
        return {row["path"]: (row["codec"] or "").lower() for row in cursor.fetchall()}

    def put_probe_cache(
        self,
        path: str,
        codec: str | None,
        bitrate_kbps: int | None = None,
        pix_fmt: str | None = None,
        width: int | None = None,
        height: int | None = None,
        duration_sec: float | None = None,
    ) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO probe_cache
                    (path, codec, bitrate_kbps, pix_fmt, width, height, duration_sec, probed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, datetime('now'))
                ON CONFLICT(path) DO UPDATE SET
                    codec = excluded.codec,
                    bitrate_kbps = excluded.bitrate_kbps,
                    pix_fmt = excluded.pix_fmt,
                    width = excluded.width,
                    height = excluded.height,
                    duration_sec = excluded.duration_sec,
                    probed_at = excluded.probed_at
                """,
                (path, codec, bitrate_kbps, pix_fmt, width, height, duration_sec),
            )

    def get_done_paths(self) -> set[str]:
        """All dropbox_paths that reached DONE — already transcoded."""
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT DISTINCT dropbox_path FROM jobs WHERE state = ?",
            (JobState.DONE.value,),
        )
        return {row["dropbox_path"] for row in cursor.fetchall()}

    def get_skipped_hevc_paths(self) -> set[str]:
        """All dropbox_paths the daemon already classified as native HEVC."""
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT DISTINCT dropbox_path FROM jobs WHERE state = ?",
            (JobState.SKIPPED_HEVC.value,),
        )
        return {row["dropbox_path"] for row in cursor.fetchall()}
