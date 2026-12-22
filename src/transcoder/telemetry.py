"""Status publisher: push a redacted health snapshot to GitHub on a timer.

The daemon runs on a machine we can't reach directly, so to keep an eye on it
remotely it periodically publishes a small Markdown snapshot (version, what the
pipeline is doing or why it stopped, job counts, disk free) to a dedicated
branch in the GitHub repo. A reader (a human or a scheduled assistant session)
can then pull that one file every few hours and diagnose without anyone copying
logs by hand.

Design notes:
  * Numbers only while the repo is public. Log and crash tails name clients and
    files, so they are added only when GitHub answers, right before publishing,
    that the repo is private.
  * On by default, but silent without a token. The token is
    reused from the incidents reporter (or the GITHUB_TOKEN env var), so there
    is usually nothing new to set up.
  * Publishes ONE file per machine: ``<branch>:/telemetry/<pc>-status.md``,
    overwritten in place each interval (the branch keeps the history).
  * Network/IO failures only warn and retry next interval — telemetry must
    never take the daemon down. The token is never logged or published.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import shutil
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from .progress import REGISTRY
from .utils import SUBPROCESS_FLAGS

if TYPE_CHECKING:
    from .config import Config
    from .database import Database

logger = logging.getLogger(__name__)

GITHUB_API = "https://api.github.com"
ISSUE_LABEL = "telemetry"


def _tail(path: Path, max_lines: int, max_bytes: int = 96 * 1024) -> str:
    """Return the last ``max_lines`` lines of a (possibly large) text file.

    Only the trailing ``max_bytes`` are read so a multi-MB log stays cheap.
    """
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - max_bytes))
            data = f.read().decode("utf-8", errors="replace")
        # Drop a possibly-partial first line when we seeked into the middle.
        lines = data.splitlines()
        if size > max_bytes and len(lines) > 1:
            lines = lines[1:]
        return "\n".join(lines[-max_lines:])
    except FileNotFoundError:
        return ""
    except Exception as e:  # pragma: no cover — defensive
        return f"(could not read {path.name}: {e})"


def _human_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


class StatusPublisher(threading.Thread):
    """Periodically publishes a health snapshot to GitHub."""

    def __init__(
        self,
        config: "Config",
        db: "Database",
        stop_event: threading.Event,
        log_dir: Path,
        token: str,
        stall_monitor=None,
        dispatcher=None,
    ) -> None:
        super().__init__(name="status-publisher", daemon=True)
        self.stall_monitor = stall_monitor
        self.dispatcher = dispatcher
        # Response headers of the last GitHub call (token scopes are there).
        self._last_headers: dict[str, str] = {}
        self._token_scopes: str | None = None
        # None until the first attempt to write the snapshot file.
        self._can_write_files: bool | None = None
        self._issue_number: int | None = None
        self.config = config
        self.db = db
        self.stop_event = stop_event
        self.log_dir = Path(log_dir)
        self.token = token
        self._started_at = time.time()
        self._last_crash_size = self._crash_size()

    # ----------------------------------------------------------------- helpers

    @property
    def _t(self):
        return self.config.telemetry

    def _pc(self) -> str:
        try:
            return socket.gethostname() or "unknown-pc"
        except Exception:  # pragma: no cover — defensive
            return "unknown-pc"

    def _slug(self, name: str) -> str:
        return "".join(c if c.isalnum() or c in "-_" else "-" for c in name).strip("-") or "pc"

    def _path(self) -> str:
        return f"telemetry/{self._slug(self._pc())}-status.md"

    def _crash_size(self) -> int:
        try:
            return (self.log_dir / "crash.log").stat().st_size
        except OSError:
            return 0

    # ------------------------------------------------------------- report body

    def _build_report(self, include_logs: bool = False) -> str:
        """The snapshot. Without `include_logs` it holds numbers only: no log
        lines, no file, folder or client names, no error texts. That is the
        only form that may leave the machine while the repo is public."""
        from . import __version__

        now = datetime.now(timezone.utc)
        lines: list[str] = []
        lines.append(f"# HeavyDrops status — {self._pc()}")
        lines.append("")
        lines.append(f"- generated: `{now.isoformat()}`  (UTC)")
        lines.append(f"- version: `{__version__}`")
        lines.append(
            f"- publisher uptime: `{(time.time() - self._started_at) / 3600:.1f} h` "
            "(time since this daemon process started)"
        )
        lines.append(f"- pipeline: {self._pipeline_line()}")

        # Disk free on the drive that holds the logs/work dir.
        try:
            du = shutil.disk_usage(str(self.log_dir))
            pct = 100 * du.free / du.total if du.total else 0
            lines.append(
                f"- disk free: `{_human_bytes(du.free)}` of "
                f"`{_human_bytes(du.total)}` ({pct:.0f}% free)"
            )
        except Exception:
            lines.append("- disk free: (unavailable)")

        # Job-state counts + today's savings.
        try:
            stats = self.db.get_stats()
            sc = stats.get("state_counts", {})
            counts = ", ".join(f"{k}={v}" for k, v in sorted(sc.items())) or "(none)"
            lines.append(f"- jobs by state: `{counts}`")
            lines.append(f"- jobs total: `{stats.get('total_jobs', 0)}`")
        except Exception as e:
            lines.append(f"- jobs: (db error: {type(e).__name__})")
        for label, since in (
            ("today", datetime.now().astimezone().replace(
                hour=0, minute=0, second=0, microsecond=0)),
            ("last 7 days", now - timedelta(days=7)),
        ):
            try:
                sav = self.db.get_savings_stats(since=since.astimezone(timezone.utc))
                lines.append(
                    f"- {label}: `{sav.get('jobs', 0) or 0}` transcodes done, "
                    f"`{_human_bytes(sav.get('bytes_saved', 0) or 0)}` saved"
                )
            except Exception:
                pass
        try:
            why = ", ".join(f"{k}={v}" for k, v in self.db.corrupt_reasons().items())
            lines.append(f"- marked corrupt, by reason: `{why or 'none'}`")
        except Exception:
            pass
        try:
            tally = json.loads(self.db.get_setting("corrupt_recheck.tally") or "{}")
            if tally:
                lines.append(f"- second look at unreadable videos: `{sum(tally.values())} opened`: "
                             + ", ".join(f"`{k}={v}`" for k, v in sorted(tally.items())))
        except Exception:
            pass
        try:
            spared = self.db.spared_downloads()
            lines.append(
                f"- nothing to convert, seen before downloading: "
                f"`{sum(n for n, _ in spared.values())} videos, "
                f"{_human_bytes(sum(b for _, b in spared.values()))}`"
                + "".join(f", `{k}={n}`" for k, (n, _) in sorted(spared.items()))
            )
        except Exception:
            pass
        try:
            lines.append("- transparent and master .mov, past conversions: "
                         + ", ".join(f"`{k}={v}`" for k, v in self.db.alpha_history().items()))
        except Exception:
            pass
        lines.extend(self._staging_lines())
        lines.extend(self._worker_lines())
        lines.extend(self._update_lines())

        crash_path = self.log_dir / "crash.log"
        crash_size = self._crash_size()
        grew = crash_size > self._last_crash_size
        self._last_crash_size = crash_size
        lines.append("")
        if not crash_size:
            lines.append("## crash.log — empty ✅ (no silent crashes recorded)")
        else:
            flag = " ⚠️ **NEW since last report**" if grew else ""
            lines.append(f"## crash.log — `{_human_bytes(crash_size)}`{flag}")

        if not include_logs:
            lines.append("")
            lines.append("_Log lines and file names are left out while the repo is public._")
            return "\n".join(lines) + "\n"

        if crash_size:
            lines += ["", "```", _tail(crash_path, 60), "```"]
        n = max(10, int(self._t.log_tail_lines))
        lines += [
            "", f"## transcoder.log — last {n} lines", "", "```",
            _tail(self.log_dir / "transcoder.log", n) or "(no log yet)", "```",
        ]
        return "\n".join(lines) + "\n"

    def _download_pause_note(self) -> str:
        """'' unless the downloads-only pause is on."""
        d = self.dispatcher
        if d is None or not d.is_download_paused():
            return ""
        since, left = d.download_paused_since, d.download_pause_remaining_sec()
        who = str(d.download_paused_by).split(" (")[0]
        return (
            "**downloads paused**"
            + (f" for {(time.time() - since) / 3600:.1f} h by {who}" if since else "")
            + (f", {left / 3600:.1f} h left" if left else ", until someone resumes them")
        )

    def _pipeline_line(self) -> str:
        try:
            downloads = self._download_pause_note()
            if self.dispatcher is not None and self.dispatcher.is_paused():
                left = self.dispatcher.pause_remaining_sec()
                since = getattr(self.dispatcher, "paused_since", None)
                who = str(getattr(self.dispatcher, "paused_by", "")).split(" (")[0]
                return (
                    "**paused**"
                    + (f" for {(time.time() - since) / 3600:.1f} h by {who}" if since else "")
                    + (f", {left / 3600:.1f} h left" if left else ", until someone resumes it")
                    + (f"; {downloads}" if downloads else "")
                )
            stall = self.stall_monitor.check() if self.stall_monitor is not None else None
        except Exception:
            return "(unavailable)"
        # Stall texts hold numbers only, by design (see stall.py).
        if stall:
            return f"**{stall.headline}** — {stall.detail}" + (f" ({downloads})" if downloads else "")
        if downloads:
            return f"{downloads}; encoding and uploads continue"
        return "`moving or caught up`"

    def _staging_lines(self) -> list[str]:
        """What the daemon itself holds on disk, by kind of file."""
        sizes = {"whole inputs": [0, 0], "partial downloads": [0, 0], "other": [0, 0]}
        try:
            for d in Path(self.config.local_staging_dir).iterdir():
                if not d.is_dir():
                    continue
                for f in d.iterdir():
                    kind = ("partial downloads" if f.name.endswith(".partial")
                            else "whole inputs" if f.stem == "input" else "other")
                    sizes[kind][0] += 1
                    sizes[kind][1] += f.stat().st_size
        except (OSError, AttributeError, TypeError):
            return []
        out = ["- staging: " + ", ".join(
            f"`{n} {k} ({_human_bytes(b)})`" for k, (n, b) in sizes.items())]
        from .utils import network_link_mbps
        mbps = network_link_mbps()
        if mbps:
            out.append(f"- network link: `{mbps} Mbps`"
                       + (" ⚠️ expected 1000" if mbps <= 100 else ""))
        return out

    def _worker_lines(self) -> list[str]:
        """What each worker is doing, without saying to which file."""
        out = []
        try:
            for w in REGISTRY.workers_snapshot():
                size = f" of {_human_bytes(w['bytes_total'])}" if w["bytes_total"] else ""
                enc = f" {w['encoder']}" if w["encoder"] else ""
                out.append(
                    f"- worker {w['worker']}: `{w['stage']}{enc} {w['percent']:.0f}%{size}`, "
                    f"{w['elapsed_sec'] / 60:.0f} min in"
                )
            quiet = time.time() - REGISTRY.last_progress_at
            out.append(f"- last byte moved or frame encoded: `{quiet / 60:.0f} min ago`")
        except Exception:
            pass
        return out

    def _update_lines(self) -> list[str]:
        """Would updates and this report keep working with a private repo?"""
        out = []
        try:
            from .updater import read_status
            st = read_status(self.db)
            result = f"failed ({st.error.split(':')[0]})" if st.error else "ok"
            out.append(f"- update check: `{result}`, latest `{st.latest_tag or '?'}`")
        except Exception:
            pass
        scopes = self._token_scopes
        if scopes is None:
            kind = "not checked yet"
        elif scopes == "":
            kind = "fine-grained"
        else:
            kind = f"classic, scopes: {scopes}"
        writes = {None: "not tried yet", True: "yes", False: "no"}[self._can_write_files]
        out.append(f"- GitHub token: `{kind}`, can write files: `{writes}`")
        try:
            r = subprocess.run(["git", "--version"], capture_output=True, text=True, encoding="utf-8", errors="replace",
                               timeout=10, **SUBPROCESS_FLAGS)
            out.append(f"- {(r.stdout or '').strip() or 'git: no version'}")
        except (OSError, subprocess.SubprocessError):
            out.append("- git: not found")
        return out

    def _repo_is_private(self) -> bool:
        """Asked before every snapshot. Anything but a clear yes means no."""
        status, info = self._request("GET", f"/repos/{self._t.github_repo}")
        if status == 200:
            self._token_scopes = self._last_headers.get("x-oauth-scopes", "")
        return status == 200 and isinstance(info, dict) and info.get("private") is True

    # ----------------------------------------------------------- github plumbing

    def _request(
        self, method: str, path: str, payload: dict | None = None
    ) -> tuple[int, dict | list | None]:
        url = f"{GITHUB_API}{path}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            url,
            data=data,
            method=method,
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": f"Bearer {self.token}",
                "User-Agent": "heavydrops-telemetry",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read().decode("utf-8")
                self._last_headers = {k.lower(): v for k, v in resp.headers.items()}
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as e:
            try:
                body = json.loads(e.read().decode("utf-8"))
            except Exception:
                body = None
            return e.code, body

    def _ensure_branch(self) -> None:
        """Create the telemetry branch off the default branch if it's missing."""
        repo, branch = self._t.github_repo, self._t.branch
        status, _ = self._request("GET", f"/repos/{repo}/git/ref/heads/{branch}")
        if status == 200:
            return
        # Find the default branch's tip and branch from it.
        s1, repo_info = self._request("GET", f"/repos/{repo}")
        if s1 != 200 or not isinstance(repo_info, dict):
            raise RuntimeError(f"cannot read repo {repo} (HTTP {s1})")
        default = repo_info.get("default_branch", "main")
        s2, ref = self._request("GET", f"/repos/{repo}/git/ref/heads/{default}")
        if s2 != 200 or not isinstance(ref, dict):
            raise RuntimeError(f"cannot read default branch {default} (HTTP {s2})")
        sha = ref["object"]["sha"]
        s3, _ = self._request(
            "POST", f"/repos/{repo}/git/refs",
            {"ref": f"refs/heads/{branch}", "sha": sha},
        )
        if s3 not in (200, 201):
            raise RuntimeError(f"cannot create branch {branch} (HTTP {s3})")
        logger.info("telemetry: created branch '%s' for status snapshots", branch)

    def _publish(self, content: str) -> None:
        repo, branch, path = self._t.github_repo, self._t.branch, self._path()
        # Need the current blob sha to update an existing file.
        status, data = self._request(
            "GET", f"/repos/{repo}/contents/{path}?ref={branch}"
        )
        sha = data.get("sha") if status == 200 and isinstance(data, dict) else None
        body = {
            "message": f"telemetry: {self._pc()} {datetime.now(timezone.utc):%Y-%m-%d %H:%M}Z",
            "content": base64.b64encode(content.encode("utf-8")).decode("ascii"),
            "branch": branch,
        }
        if sha:
            body["sha"] = sha
        st, resp = self._request("PUT", f"/repos/{repo}/contents/{path}", body)
        if st not in (200, 201):
            raise RuntimeError(f"PUT {path} → HTTP {st}: {resp}")

    def _publish_to_issue(self, content: str) -> None:
        """Fallback for a token that may open issues but not write files: keep
        the snapshot in the body of ONE issue, edited in place (no comments)."""
        repo = self._t.github_repo
        title = f"[telemetry] {self._pc()} status"
        if self._issue_number is None:
            st, found = self._request(
                "GET", f"/repos/{repo}/issues?state=open&labels={ISSUE_LABEL}&per_page=100")
            for issue in found if st == 200 and isinstance(found, list) else []:
                if issue.get("title") == title:
                    self._issue_number = int(issue["number"])
        if self._issue_number is not None:
            st, _ = self._request(
                "PATCH", f"/repos/{repo}/issues/{self._issue_number}", {"body": content})
            if st == 200:
                return
            self._issue_number = None
        st, new = self._request(
            "POST", f"/repos/{repo}/issues",
            {"title": title, "body": content, "labels": [ISSUE_LABEL]})
        if st != 201 or not isinstance(new, dict):
            raise RuntimeError(f"could not write the status issue (HTTP {st})")
        self._issue_number = int(new["number"])

    def _snapshot(self) -> None:
        """Build and publish one snapshot."""
        private = self._repo_is_private()
        before = self._can_write_files
        if before is False:
            # Permissions don't change by themselves; a restart checks again.
            self._publish_to_issue(self._build_report(include_logs=private))
            return
        try:
            self._publish(self._build_report(include_logs=private))
            self._can_write_files = True
        except RuntimeError as e:
            self._can_write_files = False
            logger.info("telemetry: %s; using an issue instead", e)
            self._publish_to_issue(self._build_report(include_logs=private))
            return
        if before is not True:
            # The report just sent was written before we knew this.
            self._publish(self._build_report(include_logs=private))

    # ---------------------------------------------------------------- thread loop

    def run(self) -> None:
        if not self._t.enabled:
            logger.info("telemetry: disabled in config; publisher exiting")
            return
        if not self.token:
            logger.warning(
                "telemetry: enabled but no token (set telemetry.github_token, "
                "reuse incidents.github_token, or GITHUB_TOKEN env); publisher exiting"
            )
            return

        logger.info(
            "telemetry: publishing %s → %s@%s every %d min",
            self._path(), self._t.github_repo, self._t.branch, self._t.interval_minutes,
        )
        # Small initial delay so the first snapshot has some runtime context.
        if self.stop_event.wait(min(60, self._t.interval_minutes * 60)):
            return
        try:
            self._ensure_branch()
        except Exception as e:
            logger.info("telemetry: no '%s' branch (%s)", self._t.branch, e)

        interval = max(60, int(self._t.interval_minutes) * 60)
        while not self.stop_event.is_set():
            try:
                self._snapshot()
                logger.debug("telemetry: snapshot published")
            except Exception:
                logger.warning(
                    "telemetry: publish failed (retrying next interval)", exc_info=True
                )
            if self.stop_event.wait(interval):
                break
        logger.info("telemetry: publisher stopped")
