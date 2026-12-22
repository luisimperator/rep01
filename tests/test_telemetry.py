"""Tests for the telemetry status publisher (offline — no network calls)."""
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder.telemetry import StatusPublisher, _tail, _human_bytes


class _FakeDB:
    def get_stats(self):
        return {
            "state_counts": {"done": 12, "downloading": 2, "failed": 1},
            "total_jobs": 15,
        }

    def get_savings_stats(self, since=None):
        return {"jobs": 4, "bytes_saved": 5 * 1024 ** 3}


def _make_publisher(tmp_path, *, enabled=True, token="tok", tail_lines=50):
    tele = SimpleNamespace(
        enabled=enabled,
        github_repo="luisimperator/rep01",
        github_token=token,
        branch="telemetry",
        interval_minutes=30,
        log_tail_lines=tail_lines,
    )
    config = SimpleNamespace(telemetry=tele)
    return StatusPublisher(config, _FakeDB(), threading.Event(), tmp_path, token)


def test_tail_returns_last_lines(tmp_path):
    p = tmp_path / "log.txt"
    p.write_text("\n".join(f"line{i}" for i in range(100)), encoding="utf-8")
    out = _tail(p, 5)
    assert out.splitlines() == ["line95", "line96", "line97", "line98", "line99"]


def test_tail_missing_file_is_empty(tmp_path):
    assert _tail(tmp_path / "nope.log", 10) == ""


def test_human_bytes():
    assert _human_bytes(0) == "0.0 B"
    assert _human_bytes(1536) == "1.5 KB"
    assert _human_bytes(5 * 1024 ** 3) == "5.0 GB"


def test_report_includes_core_sections(tmp_path):
    (tmp_path / "transcoder.log").write_text(
        "2026-06-09 10:00:00 - INFO - Transcode complete: foo.mov\n", encoding="utf-8"
    )
    pub = _make_publisher(tmp_path)
    report = pub._build_report(include_logs=True)
    assert "HeavyDrops status" in report
    assert "jobs by state" in report and "done=12" in report
    assert "today" in report and "5.0 GB" in report and "saved" in report
    assert "transcoder.log" in report
    assert "Transcode complete: foo.mov" in report
    # No crash file yet → reported as empty/clean.
    assert "crash.log — empty" in report


def test_report_flags_new_crash(tmp_path):
    (tmp_path / "transcoder.log").write_text("hello\n", encoding="utf-8")
    pub = _make_publisher(tmp_path)
    # Crash appears after the publisher started → must be flagged NEW.
    (tmp_path / "crash.log").write_text(
        "UNHANDLED EXCEPTION (thread 'transcoder-1')\nRuntimeError: boom\n",
        encoding="utf-8",
    )
    report = pub._build_report(include_logs=True)
    assert "NEW since last report" in report
    assert "RuntimeError: boom" in report
    # Second report with no further growth → no longer flagged NEW.
    report2 = pub._build_report()
    assert "NEW since last report" not in report2


def test_path_is_per_machine(tmp_path):
    pub = _make_publisher(tmp_path)
    path = pub._path()
    assert path.startswith("telemetry/") and path.endswith("-status.md")


def test_run_exits_when_disabled(tmp_path):
    pub = _make_publisher(tmp_path, enabled=False)
    pub.run()  # returns immediately, no network


def test_run_exits_without_token(tmp_path):
    pub = _make_publisher(tmp_path, token="")
    pub.run()  # returns immediately, no network


# ----------------------------------------------------- public repo: numbers only

def _leaky_machine(tmp_path):
    """A machine whose logs, crash file and live jobs all name a client."""
    (tmp_path / "transcoder.log").write_text("Uploading /Clients/ACME/secret cut.mp4\n")
    (tmp_path / "crash.log").write_text("OSError: /Clients/ACME/secret cut.mp4\n")
    pub = _make_publisher(tmp_path)
    pub.db.get_setting = lambda key, default=None: {
        "updater.last_error": "HTTPError: /Clients/ACME/secret cut.mp4",
        "updater.latest_tag": "v1.0.0",
    }.get(key, default)
    return pub


def test_public_report_has_numbers_but_no_names(tmp_path):
    from transcoder.progress import REGISTRY

    pub = _leaky_machine(tmp_path)
    REGISTRY.begin("downloader-0", "download", 7, "/Clients/ACME/secret cut.mp4",
                   bytes_total=10 * 1024 ** 3)
    REGISTRY.update("downloader-0", bytes_done=5 * 1024 ** 3)
    try:
        report = pub._build_report(include_logs=False)
    finally:
        REGISTRY.end("downloader-0")
    assert "ACME" not in report and "secret" not in report and ".mp4" not in report
    assert "worker downloader-0: `download 50% of 10.0 GB`" in report
    assert "done=12" in report and "crash.log — `" in report
    assert "update check: `failed (HTTPError)`" in report


def _run_once(pub, repo_answer):
    """Run the publisher for one snapshot against a fake GitHub."""
    sent = []

    def request(method, path, payload=None):
        if method == "GET" and path == "/repos/luisimperator/rep01":
            return repo_answer
        if method == "PUT":
            import base64
            sent.append(base64.b64decode(payload["content"]).decode("utf-8"))
            pub.stop_event.set()
            return 201, {}
        return 200, {}

    pub._request = request
    waits = iter([False])
    pub.stop_event.wait = lambda _t=None: next(waits, True)
    pub.run()
    assert sent, "nothing published"
    return "".join(sent)


def test_logs_are_published_only_to_a_private_repo(tmp_path):
    assert "ACME" in _run_once(_leaky_machine(tmp_path), (200, {"private": True}))


def test_public_or_unknown_visibility_means_no_logs(tmp_path):
    for answer in ((200, {"private": False}), (200, {}), (404, None), (500, None)):
        assert "ACME" not in _run_once(_leaky_machine(tmp_path), answer), answer


def test_stall_reason_is_in_the_report(tmp_path):
    from transcoder.stall import Stall

    pub = _make_publisher(tmp_path)
    pub.stall_monitor = SimpleNamespace(check=lambda: Stall(
        "disk", 0.0, "Downloads stopped: not enough free disk", "For 5 hours."))
    assert "**Downloads stopped: not enough free disk** — For 5 hours." in pub._build_report()


def test_token_without_file_access_keeps_one_issue_up_to_date(tmp_path):
    """Same privacy rule, one issue edited in place, never a comment."""
    pub = _leaky_machine(tmp_path)
    calls = []

    def request(method, path, payload=None):
        calls.append((method, path.split("?")[0]))
        if path == "/repos/luisimperator/rep01":
            return 200, {"private": False}
        if method == "PUT":
            return 403, {"message": "Resource not accessible"}
        if method in ("POST", "PATCH"):
            assert "ACME" not in payload["body"]
            assert "can write files: `no`" in payload["body"]
            return (201, {"number": 9}) if method == "POST" else (200, {})
        return 200, []

    pub._request = request
    pub._snapshot()
    pub._snapshot()
    writes = [c for c in calls if c[0] in ("POST", "PATCH")]
    assert writes == [("POST", "/repos/luisimperator/rep01/issues"),
                      ("PATCH", "/repos/luisimperator/rep01/issues/9")]


def test_first_report_already_says_it_can_write(tmp_path):
    sent = _run_once(_leaky_machine(tmp_path), (200, {"private": False}))
    assert "can write files: `yes`" in sent
