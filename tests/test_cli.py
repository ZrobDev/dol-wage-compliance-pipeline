"""The CLI's own contract: exit codes and the summary line. The ingest rules are tested at the
ingest interface in test_ingest.py."""

import pytest

from pipeline import cli, warehouse
from pipeline.ingest import IngestError, Outcome

WATERMARK = "2026-11-03T00:18:04"


def fake_ingest(monkeypatch, result):
    monkeypatch.setenv("DOL_API_KEY", "TESTKEY-not-real-123")

    class FakeConn:
        def close(self):
            pass

    def ingest(client, store, **kwargs):
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(warehouse, "connect", lambda: FakeConn())
    monkeypatch.setattr(cli, "ingest", ingest)


@pytest.mark.parametrize("flags", [[], ["--defer-load"]])
def test_summary_line_is_the_last_stdout_line(tmp_path, monkeypatch, capsys, flags):
    # whd_weekly's ping_ok sends this line as the ping body; --defer-load still parses (ADR 0005).
    fake_ingest(monkeypatch, Outcome(pages=2, fetched=3, loaded=4, since=None))
    assert cli.main(["ingest", *flags, "--state-dir", str(tmp_path)]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1] == "pages=2 fetched=3 loaded=4 since=full"


def test_quiet_outcome_exits_with_the_empty_code_only_when_asked(tmp_path, monkeypatch):
    fake_ingest(monkeypatch, Outcome(pages=0, fetched=0, loaded=0, since=WATERMARK))
    argv = ["ingest", "--state-dir", str(tmp_path)]
    assert cli.main(argv) == 0
    assert cli.main([*argv, "--empty-exit-code", "99"]) == 99


def test_work_done_never_exits_with_the_empty_code(tmp_path, monkeypatch):
    fake_ingest(monkeypatch, Outcome(pages=0, fetched=0, loaded=5, since=WATERMARK))
    assert cli.main(["ingest", "--state-dir", str(tmp_path), "--empty-exit-code", "99"]) == 0


def test_ingest_error_exits_2_with_the_message(tmp_path, monkeypatch, capsys):
    fake_ingest(monkeypatch, IngestError("WHD API returned HTTP 502"))
    assert cli.main(["ingest", "--state-dir", str(tmp_path), "--empty-exit-code", "99"]) == 2
    assert "HTTP 502" in capsys.readouterr().err
