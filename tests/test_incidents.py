"""A problem that keeps happening must not flood its GitHub issue (v8.6.0)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import incidents  # noqa: E402


def test_one_comment_a_day_on_an_open_issue(monkeypatch):
    clock = [1_000_000.0]
    monkeypatch.setattr(incidents.time, "time", lambda: clock[0])
    r = incidents.IncidentReporter("a/b", "tok", throttle_sec=600)
    log = []
    monkeypatch.setattr(r, "_find_open_issue", lambda fp: None)
    monkeypatch.setattr(r, "_create_issue", lambda *a: log.append("issue") or 7)
    monkeypatch.setattr(r, "_issue_open", lambda n: True)
    monkeypatch.setattr(r, "_add_comment", lambda n, b: log.append("comment") or True)
    for _ in range(3 * 24):            # fails once an hour for three days
        r.report("transcode-fail", "x.mov")
        clock[0] += 3600
    assert log == ["issue", "comment", "comment"]
