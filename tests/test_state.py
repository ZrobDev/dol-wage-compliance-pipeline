import json
import os
import re
import subprocess
import sys

import pytest

from pipeline import cli, state
from pipeline.state import (
    ENV_VAR,
    EXIT_BAD_STATE_DIR,
    EXIT_LOCKED,
    LOCK_NAME,
    MARKER_NAME,
    StateDir,
    StateDirError,
    StateDirLocked,
)


def resolved(flag):
    """The state dir that `state.open` resolves, with its lock released again."""
    with state.open(flag) as sd:
        return sd.path


def test_flag_wins_over_env(tmp_path, monkeypatch):
    monkeypatch.setenv(ENV_VAR, str(tmp_path / "env"))
    assert resolved(tmp_path / "flag") == tmp_path / "flag"
    assert (tmp_path / "flag").is_dir()


def provisioned(path):
    path.mkdir(parents=True, exist_ok=True)
    (path / MARKER_NAME).touch()
    return path


def test_env_is_used_when_it_names_the_provisioned_volume(tmp_path, monkeypatch):
    monkeypatch.setenv(ENV_VAR, str(provisioned(tmp_path)))
    assert resolved(None) == tmp_path


def test_env_dir_without_the_marker_is_refused(tmp_path, monkeypatch):
    # What a runtime leaves when it auto-creates a missing bind source: an empty directory.
    monkeypatch.setenv(ENV_VAR, str(tmp_path))
    with pytest.raises(StateDirError, match=MARKER_NAME):
        resolved(None)


def test_env_dir_is_never_created(tmp_path, monkeypatch):
    # A missing mount must fail, not fall back to the container's writable layer.
    missing = tmp_path / "not-mounted"
    monkeypatch.setenv(ENV_VAR, str(missing))
    with pytest.raises(StateDirError, match="does not exist"):
        resolved(None)
    assert not missing.exists()


@pytest.mark.parametrize("value", ["", "  "])
def test_empty_env_is_refused_not_treated_as_unset(tmp_path, monkeypatch, value):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(ENV_VAR, value)
    with pytest.raises(StateDirError, match="empty"):
        resolved(None)
    assert not (tmp_path / "state").exists()


def test_env_must_be_absolute(monkeypatch):
    monkeypatch.setenv(ENV_VAR, "state")
    with pytest.raises(StateDirError, match="absolute"):
        resolved(None)


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_env_must_be_writable(tmp_path, monkeypatch):
    read_only = provisioned(tmp_path / "ro")
    read_only.chmod(0o555)
    monkeypatch.setenv(ENV_VAR, str(read_only))
    with pytest.raises(StateDirError, match="not writable"):
        resolved(None)


def test_default_is_created_when_nothing_is_configured(tmp_path, monkeypatch):
    monkeypatch.delenv(ENV_VAR, raising=False)
    monkeypatch.chdir(tmp_path)
    assert resolved(None).resolve() == (tmp_path / "state").resolve()
    assert (tmp_path / "state").is_dir()


HOLDER = (
    "import sys, time; from pathlib import Path; from pipeline import state\n"
    "with state.open(Path(sys.argv[1])):\n"
    "    print('held', flush=True); time.sleep(30)"
)


def test_second_writer_is_refused_while_the_first_holds_the_lock(tmp_path):
    # The holder is another process, as an overlapping Airflow task would be.
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            HOLDER,
            str(tmp_path),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "held"
        with pytest.raises(StateDirLocked), state.open(tmp_path):
            pass
    finally:
        holder.kill()
        holder.wait()
    # The kernel drops the lock with the process: a killed task never leaves it stuck.
    with state.open(tmp_path):
        pass


def test_cli_exits_with_bad_state_dir_code_and_touches_nothing(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv(ENV_VAR, str(tmp_path / "not-mounted"))
    assert cli.main(["load"]) == EXIT_BAD_STATE_DIR
    assert "does not exist" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == []


def test_cli_exits_with_locked_code_before_connecting(tmp_path, monkeypatch):
    monkeypatch.setattr(
        cli.warehouse, "DuckDB", lambda path: pytest.fail("opened the warehouse while locked")
    )
    with state.open(tmp_path):
        # flock locks belong to the open file, so a second open in this process conflicts.
        assert cli.main(["load", "--state-dir", str(tmp_path)]) == EXIT_LOCKED


def test_warehouse_file_sits_on_the_state_volume_outside_the_page_glob(tmp_path):
    sd = StateDir(tmp_path)
    assert sd.warehouse == tmp_path / "warehouse" / "whd.duckdb"
    assert sd.warehouse not in sd.pending()


def test_lock_file_is_outside_the_page_glob(tmp_path):
    with state.open(tmp_path) as sd:
        pass
    assert (tmp_path / LOCK_NAME).exists()
    assert sd.pending() == []


@pytest.mark.parametrize(
    ("written_at", "logged"),
    [("2026-11-01T00:00:00+00:00", "2026-11-01T00:00:00+00:00"), (None, "unknown")],
)
def test_resume_reads_a_checkpoint_the_host_volume_holds(tmp_path, caplog, written_at, logged):
    # Written by hand, as an older run left it on the volume (early checkpoints had no
    # written_at), so a change to the read side of the format fails here.
    saved = {"offset": 4, "since": None}
    if written_at:
        saved["written_at"] = written_at
    (tmp_path / "whd_checkpoint.json").write_text(json.dumps(saved))
    with caplog.at_level("WARNING"):
        assert StateDir(tmp_path).resume(False, no_watermark) == (None, 4)
    assert f"checkpoint written at {logged}" in caplog.text


def test_resume_logs_when_the_checkpoint_was_written(tmp_path, caplog):
    sd = StateDir(tmp_path)
    sd.advance(4, None)
    with caplog.at_level("WARNING"):
        assert sd.resume(False, no_watermark) == (None, 4)
    assert re.search(r"checkpoint written at \d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00", caplog.text)


# The state directory module: resume rules, page files and the lock, through StateDir.

SINCE = "2026-11-03T00:18:04"


def no_watermark():
    pytest.fail("the watermark was read although a checkpoint decides the run")


def test_resume_without_a_checkpoint_reads_the_watermark(tmp_path):
    assert StateDir(tmp_path).resume(False, lambda: SINCE) == (SINCE, 0)


def test_resume_full_without_a_checkpoint_starts_at_zero(tmp_path):
    assert StateDir(tmp_path).resume(True, no_watermark) == (None, 0)


def test_resume_finishes_an_interrupted_full_run_at_its_offset(tmp_path):
    sd = StateDir(tmp_path)
    sd.advance(6000, None)
    # Not full, yet the interrupted backfill finishes before any incremental run.
    assert sd.resume(False, no_watermark) == (None, 6000)
    assert sd.resume(True, no_watermark) == (None, 6000)


def test_resume_full_over_an_incremental_checkpoint_starts_at_zero(tmp_path):
    sd = StateDir(tmp_path)
    sd.advance(3000, SINCE)
    assert sd.resume(True, no_watermark) == (None, 0)


def test_resume_interrupted_incremental_keeps_its_since_and_restarts_at_zero(tmp_path):
    # An incremental offset counts rows in a result set that shifts as DOL updates cases.
    sd = StateDir(tmp_path)
    sd.advance(3000, SINCE)
    assert sd.resume(False, no_watermark) == (SINCE, 0)


def test_finish_clears_the_checkpoint(tmp_path):
    sd = StateDir(tmp_path)
    sd.advance(2, None)
    sd.finish()
    sd.finish()  # idempotent
    assert sd.resume(False, lambda: SINCE) == (SINCE, 0)


def test_write_page_is_deterministic_and_replaces_a_stale_version(tmp_path):
    sd = StateDir(tmp_path)
    first = sd.write_page(None, 0, [{"case_id": 1}])
    assert sd.write_page(None, 0, [{"case_id": 1}]) == first
    newer = sd.write_page(None, 0, [{"case_id": 2}])
    other = sd.write_page(None, 1, [{"case_id": 3}])
    assert newer != first
    assert sd.pending() == sorted([newer, other])


def test_pending_skips_a_half_written_page_and_the_lock(tmp_path, monkeypatch):
    with state.open(tmp_path) as sd:
        first = sd.write_page(None, 0, [{"case_id": 1}])

        def killed(source, target):
            raise KeyboardInterrupt  # the task died between writing a page and renaming it

        monkeypatch.setattr(state.os, "replace", killed)
        with pytest.raises(KeyboardInterrupt):
            sd.write_page(None, 1, [{"case_id": 2}])
        assert sd.pending() == [first]


def test_on_disk_format_is_what_the_host_volume_holds(tmp_path):
    # The live state volume holds files in this format; a change strands an interrupted run.
    sd = StateDir(tmp_path)
    page = sd.write_page(SINCE, 1500, [{"case_id": 1}])
    assert page.parent == tmp_path / "pages"
    assert page.name.startswith("whd_2026-11-03T00-18-04_00001500_")
    assert page.name.endswith(".json.gz") and len(page.name.split("_")[-1]) == 12 + 8
    sd.advance(1500, SINCE)
    saved = json.loads((tmp_path / "whd_checkpoint.json").read_text())
    assert set(saved) == {"offset", "since", "written_at"}
    assert (saved["offset"], saved["since"]) == (1500, SINCE)
    assert saved["written_at"].endswith("+00:00")
    assert not list(tmp_path.rglob("*.tmp"))


def test_open_resolves_the_dir_and_holds_the_lock(tmp_path):
    with state.open(tmp_path / "flag") as sd:
        assert sd.path == tmp_path / "flag"
        with pytest.raises(StateDirLocked), state.open(tmp_path / "flag"):
            pass
    with state.open(tmp_path / "flag"):
        pass
