"""The updater keeps working when the GitHub repo is private (v8.6.0)."""
import base64
import http.server
import json
import subprocess
import sys
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder import updater  # noqa: E402

TOKEN = "tok-123"


@pytest.fixture
def server(monkeypatch):
    """Fake GitHub. `accept` decides which Authorization header gets a 200."""
    state = {"accept": lambda auth: True, "seen": []}

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            state["seen"].append((self.path, auth))
            ok = state["accept"](auth)
            body = json.dumps({"tag_name": "v9.9.9"}).encode()
            self.send_response(200 if ok is True else ok)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    state["url"] = f"http://127.0.0.1:{srv.server_port}/"
    real = updater.urllib.request.Request
    monkeypatch.setattr(
        updater.urllib.request, "Request",
        lambda url, **k: real(url.replace("https://api.github.com/", state["url"]), **k),
    )
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    yield state
    srv.shutdown()


class TestReleaseCheck:
    def test_private_repo_is_read_with_the_token(self, server):
        server["accept"] = lambda auth: True if auth == f"Bearer {TOKEN}" else 404
        assert updater._fetch_latest_tag("a/b", 5, TOKEN) == "v9.9.9"

    def test_expired_token_does_not_break_a_public_repo(self, server):
        server["accept"] = lambda auth: 401 if auth else True
        assert updater._fetch_latest_tag("a/b", 5, TOKEN) == "v9.9.9"

    def test_without_token_nothing_is_sent(self, server):
        assert updater._fetch_latest_tag("a/b", 5) == "v9.9.9"
        assert server["seen"][-1][1] is None

    def test_auto_updater_hands_the_token_to_both_steps(self, tmp_path):
        (tmp_path / "pyproject.toml").write_text('version = "9.9.9"\n')
        check = MagicMock(return_value=updater.UpdateStatus("8", "v9.9.9", True, None, None))
        apply = MagicMock(return_value=0)
        u = updater.AutoUpdater(
            MagicMock(), "a/b", threading.Event(), auto_apply=True, install_dir=tmp_path,
            request_restart=MagicMock(), check_fn=check, apply_fn=apply, token=TOKEN,
        )
        u._tick()
        assert check.call_args.kwargs["token"] == TOKEN
        assert apply.call_args.kwargs["token"] == TOKEN
        assert apply.call_args.kwargs["allow_prompt"] is False


class TestGitPull:
    def _checkout(self, tmp_path, url):
        d = tmp_path / "co"
        subprocess.run(["git", "init", "-q", str(d)], check=True)
        subprocess.run(["git", "-C", str(d), "remote", "add", "origin", url + "a/b.git"],
                       check=True)
        return d

    def test_real_git_sends_the_token_and_never_shows_it(self, tmp_path, server, monkeypatch):
        monkeypatch.setattr(updater, "_GITHUB_HTTP", server["url"])
        d = self._checkout(tmp_path, server["url"])
        out = []
        updater.apply_update(d, log_fn=out.append, token=TOKEN, allow_prompt=False)
        expected = "Basic " + base64.b64encode(f"x-access-token:{TOKEN}".encode()).decode()
        git_calls = [a for p, a in server["seen"] if "info/refs" in p]
        assert git_calls[0] == expected
        shown = "\n".join(out) + (d / ".git" / "config").read_text()
        assert TOKEN not in shown and expected not in shown

    def test_falls_back_to_no_token(self, tmp_path, server, monkeypatch):
        monkeypatch.setattr(updater, "_GITHUB_HTTP", server["url"])
        server["accept"] = lambda auth: 403 if auth else True
        d = self._checkout(tmp_path, server["url"])
        updater.apply_update(d, log_fn=lambda _m: None, token=TOKEN, allow_prompt=False)
        assert [a for p, a in server["seen"] if "info/refs" in p][-1] is None

    def test_token_goes_only_to_github(self, tmp_path, server):
        """The remote is some other host: the header must not be sent there."""
        d = self._checkout(tmp_path, server["url"])
        updater.apply_update(d, log_fn=lambda _m: None, token=TOKEN, allow_prompt=False)
        assert {a for _p, a in server["seen"]} == {None}
