"""The reserve went from 1.2 TB to 500 GB (v8.6.1)."""
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from transcoder.config import Config, load_config, lower_old_disk_reserve  # noqa: E402
from transcoder.database import Database  # noqa: E402
from transcoder.disk_budget import DiskBudget  # noqa: E402

GB = 10 ** 9
HEAVY7 = (
    b"\xef\xbb\xbf# minha config\r\n"
    b"dropbox_token: abc\r\n"
    b"disk_budget:\r\n"
    b"  enabled: true\r\n"
    b"  max_staging_bytes: 2000000000000\r\n"
    b"  min_free_bytes: 1200000000000  # folga\r\n"
    b"  poll_interval_sec: 30\r\n"
    b"api:\r\n"
    b"  port: 9123\r\n"
)


class TestOldReserveIsLowered:
    def _load(self, tmp_path, raw):
        p = tmp_path / "config.yaml"
        p.write_bytes(raw)
        return p, load_config(p)

    def test_only_that_number_changes_in_the_file(self, tmp_path):
        p, cfg = self._load(tmp_path, HEAVY7)
        assert lower_old_disk_reserve(cfg) is True
        assert cfg.disk_budget.min_free_bytes == 500 * GB
        assert p.read_bytes() == HEAVY7.replace(b"1200000000000", b"500000000000")
        again = load_config(p)
        assert again.disk_budget.min_free_bytes == 500 * GB and again.disk_budget.enabled
        assert list(tmp_path.iterdir()) == [p]          # no temp file left

    @pytest.mark.parametrize("gb", [100, 800, 1100, 1300])
    def test_a_chosen_value_is_respected(self, tmp_path, gb):
        raw = HEAVY7.replace(b"1200000000000", str(gb * GB).encode())
        p, cfg = self._load(tmp_path, raw)
        assert lower_old_disk_reserve(cfg) is True
        assert cfg.disk_budget.min_free_bytes == gb * GB and p.read_bytes() == raw

    def test_machine_without_the_line_gets_the_new_default(self, tmp_path):
        _, cfg = self._load(tmp_path, b"dropbox_token: abc\n")
        assert cfg.disk_budget.min_free_bytes == 500 * GB

    def test_unwritable_file_applies_now_and_asks_to_retry(self, tmp_path, monkeypatch):
        p, cfg = self._load(tmp_path, HEAVY7)

        def boom(*_a):
            raise PermissionError("in use")

        monkeypatch.setattr("transcoder.config.os.replace", boom)
        assert lower_old_disk_reserve(cfg) is False
        assert cfg.disk_budget.min_free_bytes == 500 * GB
        assert p.read_bytes() == HEAVY7


class TestDownloadsStartingTogether:
    """Each used to check the free space as if the others weren't coming."""

    @pytest.fixture
    def rig(self, tmp_path, monkeypatch):
        db = Database(tmp_path / "t.db")
        db.initialize()
        staging = tmp_path / "staging"
        b = DiskBudget(staging, db, 2000 * GB, 500 * GB, 1, True)
        free = {"now": 760 * GB}
        monkeypatch.setattr(b, "_free_on_staging", lambda: free["now"])
        sizes = {}
        monkeypatch.setattr(b, "_on_disk", lambda job: sizes.get(job, 0))
        return b, free, sizes

    def test_four_at_once_stay_above_the_reserve(self, rig):
        b, _free, _sizes = rig
        assert [b.try_reserve(i, 100 * GB)[0] for i in range(4)] == [True, True, False, False]

    def test_written_bytes_are_not_counted_twice(self, rig):
        b, free, sizes = rig
        b.try_reserve(1, 100 * GB)
        sizes[1], free["now"] = 60 * GB, 700 * GB          # 60 of 100 GB landed
        assert b._still_to_write() == 40 * GB
        assert b.can_admit(160 * GB)[0] and not b.can_admit(161 * GB)[0]
        sizes[1], free["now"] = 100 * GB, 660 * GB
        assert b.can_admit(160 * GB)[0]

    def test_resumed_partial_counts_only_what_is_missing(self, rig):
        b, _free, sizes = rig
        sizes[1] = 70 * GB
        b.try_reserve(1, 30 * GB)
        assert b._still_to_write() == 30 * GB

    def test_a_given_up_download_frees_its_share(self, rig):
        b, _free, _sizes = rig
        b.try_reserve(1, 200 * GB)
        assert not b.can_admit(100 * GB)[0]
        b.release(1)
        assert b.can_admit(100 * GB)[0]

    def test_real_folder_is_measured(self, tmp_path):
        db = Database(tmp_path / "t.db")
        db.initialize()
        b = DiskBudget(tmp_path, db, 2000 * GB, 1, 1, True)
        (tmp_path / "job_3").mkdir()
        (tmp_path / "job_3" / "input.mp4.partial").write_bytes(b"x" * 1000)
        assert b._on_disk(3) == 1000 and b._on_disk(4) == 0
        assert b.wait_for_slot(3, 500, threading.Event())
        assert b._still_to_write() == 500
        (tmp_path / "job_3" / "input.mp4.partial").write_bytes(b"x" * 1500)
        assert b._still_to_write() == 0


def test_boot_lowers_once_and_then_respects_a_return_to_1200(tmp_path, monkeypatch):
    """The real Daemon.setup, stopped right after the disk budget is built."""
    from transcoder import main as m

    p = tmp_path / "config.yaml"
    p.write_bytes(HEAVY7)
    monkeypatch.setattr("transcoder.api._kill_all_ffmpeg", lambda: 0)
    monkeypatch.setattr(m, "make_client_from_config", lambda *a, **k: type(
        "D", (), {"check_connection": lambda s: True})())

    class Stop(Exception):
        pass

    def halt(*_a, **_k):
        raise Stop

    monkeypatch.setattr(m, "select_best_encoder", halt)

    def boot():
        cfg = load_config(p)
        for k in ("local_staging_dir", "local_output_dir", "log_dir"):
            setattr(cfg, k, tmp_path / k)
        cfg.database_path, cfg.lockfile_path = tmp_path / "t.db", tmp_path / "lock"
        d = m.Daemon(cfg)
        with pytest.raises(Stop):
            d.setup()
        d.db.close()
        return d.disk_budget.min_free_bytes

    assert boot() == 500 * GB
    p.write_bytes(HEAVY7)                      # Settings: back to 1200 GB
    assert boot() == 1200 * GB


def test_example_and_default_agree():
    root = Path(__file__).parent.parent
    assert "min_free_bytes: 500000000000" in (root / "config.example.yaml").read_text("utf-8")
    assert Config(dropbox_token="x").disk_budget.min_free_bytes == 500 * GB
