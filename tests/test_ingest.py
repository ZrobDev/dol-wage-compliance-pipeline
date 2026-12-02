import gzip
import json
import logging
import traceback

import httpx
import pytest

from pipeline.ingest import IngestError, fetch_page, ingest, newest_load_dt
from pipeline.state import StateDir

KEY = "TESTKEY-not-real-123"


def rows(start, count):
    return [
        {"case_id": index, "load_dt": "2026-01-01T00:00:00"}
        for index in range(start, start + count)
    ]


def client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def loader(path):
    with gzip.open(path, "rt") as page:
        return len(json.load(page))


@pytest.mark.parametrize("transient", [429, 502, 503, 504])
def test_fetch_page_retries_transient_errors(transient):
    sleeps = []
    responses = [transient, transient, 200]

    def handler(request):
        status = responses.pop(0)
        return httpx.Response(status, json={"data": rows(0, 1)})

    with client(handler) as http:
        assert fetch_page(http, api_key=KEY, offset=0, limit=10, sleep=sleeps.append) == rows(0, 1)
    assert sleeps == [5.0, 10.0]


def test_fetch_page_raises_after_retry_ceiling():
    sleeps = []

    with (
        client(lambda request: httpx.Response(429, json={"data": []})) as http,
        pytest.raises(IngestError),
    ):
        fetch_page(http, api_key=KEY, offset=0, limit=10, sleep=sleeps.append, max_retries=2)
    assert sleeps == [5.0, 10.0]


def test_ingest_resumes_a_full_checkpoint_and_restarts_over_an_incremental_one(tmp_path):
    sd = StateDir(tmp_path)
    sd.advance(20000, None)
    offsets = []

    def handler(request):
        offsets.append(int(request.url.params["offset"]))
        return httpx.Response(200, json={"data": []})

    run_ingest(tmp_path, MemoryWarehouse(), handler, page_size=10)
    assert offsets == [20000]

    sd.advance(20000, "2025-01-01T00:00:00")
    run_ingest(tmp_path, MemoryWarehouse(), handler, full=True, page_size=10)
    assert offsets[-1] == 0


def test_ingest_sends_the_incremental_filter(tmp_path):
    seen = {}

    def handler(request):
        seen.update(request.url.params)
        # One short page: rows were fetched, so the newest-load_dt canary never runs.
        return httpx.Response(200, json={"data": rows(0, 1)})

    run_ingest(tmp_path, MemoryWarehouse(watermark="2026-01-16T13:04:16"), handler)
    assert json.loads(seen["filter_object"]) == {
        "field": "load_dt",
        "operator": "gt",
        "value": "2026-01-16T13:04:16",
    }


def test_ingest_treats_204_as_no_new_rows(tmp_path):
    # The API answers 204 when no row has load_dt past the watermark.
    since = "2026-01-16T13:04:16"
    sd = StateDir(tmp_path)
    sd.advance(0, since)
    handler, seen = api(filtered=None, newest=since)
    outcome = run_ingest(tmp_path, MemoryWarehouse(), handler)
    assert (outcome.pages, outcome.fetched) == (0, 0)
    assert len([r for r in seen if "filter_object" in r]) == 1
    assert sd.resume(False, lambda: "no-checkpoint") == ("no-checkpoint", 0)
    assert sd.pending() == []


def test_ingest_writes_deterministic_pages_and_clears_checkpoint(tmp_path):
    sd = StateDir(tmp_path)
    responses = [rows(0, 2), rows(2, 1)]

    def handler(request):
        return httpx.Response(200, json={"data": responses.pop(0)})

    outcome = run_ingest(tmp_path, MemoryWarehouse(), handler, full=True, page_size=2)
    page = sd.pending()[0]
    assert page.name == page_name(tmp_path, None, 0, rows(0, 2))
    first_bytes = page.read_bytes()
    assert (outcome.pages, outcome.fetched) == (2, 3)
    assert sd.resume(False, lambda: "no-checkpoint") == ("no-checkpoint", 0)

    responses[:] = [rows(0, 2), rows(2, 1)]
    run_ingest(tmp_path, MemoryWarehouse(), handler, full=True, page_size=2)
    assert page.read_bytes() == first_bytes

    # Changed data at offset 0 replaces the older version on disk instead of sitting beside it.
    responses[:] = [rows(0, 1) + rows(5, 1), rows(2, 1)]
    run_ingest(tmp_path, MemoryWarehouse(), handler, full=True, page_size=2)
    newer = sd.pending()[0]
    assert newer.name == page_name(tmp_path, None, 0, rows(0, 1) + rows(5, 1))
    assert newer != page
    assert len(sd.pending()) == 2


def test_ingest_raises_on_500_after_a_full_page_and_keeps_the_checkpoint(tmp_path):
    calls = []

    def handler(request):
        calls.append(int(request.url.params["offset"]))
        if len(calls) == 1:
            return httpx.Response(200, json={"data": rows(0, 2)})
        return httpx.Response(500, json={"data": []})

    with pytest.raises(IngestError) as caught:
        run_ingest(tmp_path, MemoryWarehouse(), handler, full=True, page_size=2)
    assert caught.value.status == 500
    assert calls == [0, 2]
    assert StateDir(tmp_path).resume(True, lambda: None) == (None, 2)


def test_ingest_records_progress_after_each_page(tmp_path):
    calls = []

    def handler(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(200, json={"data": [{"case_id": 1}, {"case_id": 2}]})
        raise httpx.ConnectError("down")

    with pytest.raises(IngestError):
        run_ingest(tmp_path, MemoryWarehouse(), handler, full=True, page_size=2)
    sd = StateDir(tmp_path)
    assert sd.resume(True, lambda: None) == (None, 2)
    # Atomic writes leave no temporary files behind.
    assert not list(tmp_path.rglob("*.tmp"))
    assert len(sd.pending()) == 1


@pytest.mark.parametrize("body", [{"data": None}, {"data": {}}, {"rows": []}])
def test_fetch_page_rejects_a_200_without_a_data_list(body):
    with (
        client(lambda request: httpx.Response(200, json=body)) as http,
        pytest.raises(IngestError),
    ):
        fetch_page(http, api_key=KEY, offset=0, limit=1)


@pytest.mark.parametrize("kind", ["transport", "response"])
def test_fetch_page_redacts_key_everywhere(caplog, kind):
    caplog.set_level(logging.DEBUG)

    def handler(request):
        if kind == "transport":
            raise httpx.ConnectError(f"failed {request.url}", request=request)
        return httpx.Response(403, text=f"denied {KEY}", request=request)

    # Transport errors now retry before raising; the stub keeps the test from sleeping.
    with client(handler) as http, pytest.raises(IngestError) as caught:
        fetch_page(http, api_key=KEY, offset=0, limit=1, sleep=lambda _: None)
    error = caught.value
    formatted = "".join(traceback.format_exception(error))
    assert KEY not in str(error)
    assert KEY not in repr(error)
    assert KEY not in formatted
    assert KEY not in caplog.text
    assert error.__cause__ is None
    assert error.__suppress_context__ is True
    assert error.status == (None if kind == "transport" else 403)


def test_fetch_page_retries_transport_errors_then_raises_redacted():
    sleeps = []
    outcomes = ["fail", "fail", "ok"]

    def handler(request):
        if outcomes.pop(0) == "fail":
            raise httpx.ConnectError(f"failed {request.url}", request=request)
        return httpx.Response(200, json={"data": rows(0, 1)})

    with client(handler) as http:
        assert fetch_page(http, api_key=KEY, offset=0, limit=1, sleep=sleeps.append) == rows(0, 1)
    assert sleeps == [5.0, 10.0]

    def always(request):
        raise httpx.ConnectError(f"failed {request.url}", request=request)

    sleeps.clear()
    with client(always) as http, pytest.raises(IngestError) as caught:
        fetch_page(http, api_key=KEY, offset=0, limit=1, sleep=sleeps.append, max_retries=2)
    assert sleeps == [5.0, 10.0]
    assert KEY not in str(caught.value)


def test_incremental_run_restarts_at_zero_despite_a_matching_checkpoint(tmp_path):
    # The incremental result set shifts as DOL updates cases; resuming at a stale offset could
    # skip an updated case for good.
    since = "2026-01-16T13:04:16"
    StateDir(tmp_path).advance(3000, since)
    handler, seen = api(filtered=None, newest=since)
    run_ingest(tmp_path, MemoryWarehouse(), handler)
    assert [int(r["offset"]) for r in seen if "filter_object" in r] == [0]


def test_newest_load_dt_reads_the_newest_record_unfiltered():
    seen = {}

    def handler(request):
        seen.update(request.url.params)
        return httpx.Response(200, json={"data": [{"load_dt": "2026-11-03T00:18:04"}]})

    with client(handler) as http:
        assert newest_load_dt(http, api_key=KEY) == "2026-11-03T00:18:04"
    assert (seen["sort_by"], seen["sort"], seen["limit"]) == ("load_dt", "desc", "1")
    assert "filter_object" not in seen


@pytest.mark.parametrize(
    "response",
    [httpx.Response(204), httpx.Response(200, json={"data": [{"case_id": 1}]})],
)
def test_newest_load_dt_raises_without_a_load_dt(response):
    with client(lambda request: response) as http, pytest.raises(IngestError):
        newest_load_dt(http, api_key=KEY)


# The ingest interface: one call, the warehouse behind its seam, HTTP behind MockTransport.

WATERMARK = "2026-11-03T00:18:04"


class MemoryWarehouse:
    """The in-memory adapter for `ingest.Warehouse`: records each load, never loads a file twice."""

    def __init__(self, watermark=None):
        self.mark = watermark
        self.loads = []
        self.loaded = set()

    def watermark(self):
        return self.mark

    def load(self, page_files):
        self.loads.append([path.name for path in page_files])
        new = [path for path in page_files if path.name not in self.loaded]
        self.loaded.update(path.name for path in new)
        return sum(loader(path) for path in new)


def page_name(tmp_path, since, offset, data):
    """The name StateDir gives a page with this content: content-hashed, so it is deterministic."""
    return StateDir(tmp_path / "expected").write_page(since, offset, data).name


def interrupted_full_run(state_dir):
    """A full run that wrote its first 2-row page, then died. Returns that page."""
    sd = StateDir(state_dir)
    old = sd.write_page(None, 0, rows(0, 2))
    sd.advance(2, None)
    return old


def api(*, filtered=None, newest=WATERMARK, unfiltered_page=None):
    """Answer the filtered fetch with `filtered` rows (204 when empty), the newest-load_dt probe
    with `newest`, and an unfiltered page fetch with `unfiltered_page` (a status or rows)."""
    seen = []

    def handler(request):
        params = request.url.params
        seen.append(dict(params))
        if params.get("sort_by") == "load_dt":
            return httpx.Response(200, json={"data": [{"load_dt": newest}]})
        if "filter_object" in params:
            return httpx.Response(200, json={"data": filtered}) if filtered else httpx.Response(204)
        if isinstance(unfiltered_page, int):
            return httpx.Response(unfiltered_page)
        return httpx.Response(200, json={"data": unfiltered_page or []})

    return handler, seen


def run_ingest(state_dir, store, handler, *, full=False, page_size=1_500):
    with client(handler) as http:
        return ingest(
            http,
            store,
            api_key=KEY,
            state=StateDir(state_dir),
            full=full,
            page_pause=0,
            page_size=page_size,
            sleep=lambda _: None,
        )


def test_ingest_finishes_an_interrupted_run_and_loads_every_page_in_one_pass(tmp_path):
    old = interrupted_full_run(tmp_path)
    store = MemoryWarehouse(watermark=WATERMARK)
    handler, seen = api(unfiltered_page=rows(2, 1))
    outcome = run_ingest(tmp_path, store, handler)
    # The checkpoint wins over the watermark: the run resumes unfiltered at offset 2.
    assert [(r["offset"], "filter_object" in r) for r in seen] == [("2", False)]
    assert store.loads == [[old.name, page_name(tmp_path, None, 2, rows(2, 1))]]
    assert (outcome.pages, outcome.fetched, outcome.loaded, outcome.since) == (1, 1, 3, None)
    assert not outcome.quiet


def test_ingest_still_loads_what_was_fetched_when_the_api_fails(tmp_path):
    old = interrupted_full_run(tmp_path)
    store = MemoryWarehouse()
    answers = [httpx.Response(200, json={"data": rows(2, 1_500)}), httpx.Response(403)]

    def handler(request):
        return answers.pop(0)

    with pytest.raises(IngestError, match="HTTP 403"):
        run_ingest(tmp_path, store, handler)
    # This run's own full page loads along with the leftover, in the one pass after the error.
    assert store.loads == [[old.name, page_name(tmp_path, None, 2, rows(2, 1_500))]]
    # The checkpoint moved past that page, so the next run resumes after it.
    assert StateDir(tmp_path).resume(False, lambda: None) == (None, 1_502)


def test_ingest_succeeds_when_the_load_skips_identical_pages(tmp_path):
    store = MemoryWarehouse()
    handler, _ = api(unfiltered_page=rows(0, 2))
    first = run_ingest(tmp_path, store, handler, full=True)
    again = run_ingest(tmp_path, store, handler, full=True)
    # A re-fetch of unchanged data keeps its page name, so the load adds nothing.
    assert (first.fetched, first.loaded) == (2, 2)
    assert (again.fetched, again.loaded) == (2, 0)
    assert not again.quiet


def test_quiet_week_is_quiet_after_the_canary_agrees(tmp_path):
    store = MemoryWarehouse(watermark=WATERMARK)
    handler, seen = api(filtered=None, newest=WATERMARK)
    outcome = run_ingest(tmp_path, store, handler)
    assert outcome.quiet
    assert outcome.since == WATERMARK
    assert [r.get("sort_by") for r in seen] == ["case_id", "load_dt"]


def test_empty_fetch_with_newer_api_data_fails_as_a_broken_filter(tmp_path):
    store = MemoryWarehouse(watermark=WATERMARK)
    handler, _ = api(filtered=None, newest="2026-12-01T00:00:00")
    with pytest.raises(IngestError, match="past the watermark 2026-11-03T00:18:04"):
        run_ingest(tmp_path, store, handler)
    assert store.loads == [[]]


def test_leftover_pages_that_load_are_work_not_a_quiet_week(tmp_path):
    StateDir(tmp_path).write_page("2026-11-01T00:00:00", 0, rows(0, 5))
    store = MemoryWarehouse(watermark=WATERMARK)
    handler, _ = api(filtered=None, newest=WATERMARK)
    outcome = run_ingest(tmp_path, store, handler)
    assert (outcome.fetched, outcome.loaded) == (0, 5)
    assert not outcome.quiet


def test_canary_is_skipped_when_rows_were_fetched(tmp_path):
    store = MemoryWarehouse(watermark=WATERMARK)
    handler, seen = api(filtered=rows(0, 3), newest="2099-01-01T00:00:00")
    outcome = run_ingest(tmp_path, store, handler)
    assert (outcome.fetched, outcome.loaded) == (3, 3)
    assert all(r.get("sort_by") != "load_dt" for r in seen)
