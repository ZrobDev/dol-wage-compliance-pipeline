import gzip
import hashlib
import json
import logging
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

import httpx

LOGGER = logging.getLogger(__name__)
# The key travels in the query string, and httpx logs every request URL at INFO.
for _name in ("httpx", "httpcore", "urllib3"):
    logging.getLogger(_name).setLevel(logging.WARNING)
URL = "https://apiprod.dol.gov/v4/get/WHD/enforcement/json"
RETRYABLE = {429, 502, 503, 504}


class IngestError(RuntimeError):
    pass


def redact(text: str, secret: str) -> str:
    return text.replace(secret, "***") if secret else text


def _error(message: str, api_key: str, status: int | None = None) -> IngestError:
    error = IngestError(redact(message, api_key))
    error.status = status
    return error


def fetch_page(
    client: httpx.Client,
    *,
    api_key: str,
    offset: int,
    limit: int,
    since: str | None = None,
    sort_by: str = "case_id",
    descending: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    # The API documents no rate limit and sends no Retry-After; its 429 window is longer
    # than 5 minutes, so back off for up to ~50 minutes before giving up (the run resumes).
    max_retries: int = 10,
    base_delay: float = 5.0,
) -> list[dict]:
    params = {"X-API-KEY": api_key, "limit": limit, "offset": offset, "sort_by": sort_by}
    if descending:
        params["sort"] = "desc"
    if since is not None:
        params["filter_object"] = json.dumps({"field": "load_dt", "operator": "gt", "value": since})

    for attempt in range(max_retries + 1):
        try:
            response = client.get(URL, params=params)
        except httpx.TransportError:
            # Retried here, not by the DAG: one retry layer, so a bad week cannot multiply.
            if attempt < max_retries:
                sleep(min(base_delay * 2**attempt, 900))
                continue
            raise _error("WHD API transport error", api_key) from None
        except httpx.HTTPError:
            raise _error("WHD API transport error", api_key) from None
        # 204 No Content: the filter matched nothing, e.g. no load_dt past the watermark in a
        # quiet week. It is an empty page, not an error (whd_weekly failed on it 2026-11-19).
        if response.status_code == 204:
            return []
        if response.status_code == 200:
            try:
                data = response.json()["data"]
            except (ValueError, KeyError, TypeError):
                data = None
            if not isinstance(data, list):
                raise _error("WHD API returned an invalid response", api_key, 200) from None
            return data
        # 429 is the rate limit; 502-504 are transient gateway errors. 500 is not retried: the
        # API answers 500 past the end of the data, filtered or not.
        # ponytail: an incremental run whose new rows are an exact multiple of page_size ends
        # on that 500 and fails (~1 in 1,500 per quarterly DOL load); the failure ping reports
        # it. A row-count endpoint would fix it; the API offers none (probed 2026-11-20).
        if response.status_code in RETRYABLE and attempt < max_retries:
            sleep(min(base_delay * 2**attempt, 900))
            continue
        raise _error(
            f"WHD API returned HTTP {response.status_code}", api_key, response.status_code
        ) from None

    raise AssertionError("unreachable")


def newest_load_dt(client: httpx.Client, *, api_key: str, **kwargs) -> str:
    """The API's newest load_dt, read without the incremental filter.

    A filtered fetch that comes back empty while this is past the watermark means the filter is
    broken, not that the week was quiet.
    """
    data = fetch_page(
        client, api_key=api_key, offset=0, limit=1, sort_by="load_dt", descending=True, **kwargs
    )
    value = data[0].get("load_dt") if data and isinstance(data[0], dict) else None
    if not isinstance(value, str) or not value:
        raise _error("WHD API returned no load_dt for its newest record", api_key)
    return value


def _tag(since: str | None) -> str:
    return "full" if since is None else re.sub(r"[^A-Za-z0-9]", "-", since)


def _write_atomic(path: Path, body: bytes) -> None:
    # The temporary name sits outside the `whd_*.json.gz` glob, so a load never reads a page that
    # a killed task left half-written.
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(body)
    os.replace(temporary, path)


def _write_checkpoint(path: Path, offset: int, since: str | None) -> None:
    written_at = datetime.now(UTC).isoformat(timespec="seconds")
    body = {"offset": offset, "since": since, "written_at": written_at}
    _write_atomic(path, json.dumps(body).encode())


def resolve_since(state_dir: Path, full: bool, watermark: Callable[[], str | None]) -> str | None:
    """An interrupted run finishes first: its checkpoint's `since` wins over the watermark.

    Otherwise a partial backfill would already have rows, the watermark would turn the
    next run incremental, and every older record past the checkpoint would be skipped.
    """
    if full:
        return None
    checkpoint = state_dir / "whd_checkpoint.json"
    if checkpoint.exists():
        return json.loads(checkpoint.read_text()).get("since")
    return watermark()


def run(
    client: httpx.Client,
    *,
    api_key: str,
    state_dir: Path,
    since: str | None,
    sleep: Callable[[float], None] = time.sleep,
    # The API rejects responses over 6 MB (HTTP 413); rows are ~2.8 KB, so 1,500 rows is ~4.2 MB.
    page_size: int = 1_500,
    page_pause: float = 3.0,
) -> tuple[int, int]:
    """Fetch every page past `since` into page files; return (pages, rows fetched).

    Nothing is loaded here. The caller loads the pending page files in one pass (ADR 0005).
    """
    state_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = state_dir / "whd_checkpoint.json"
    pages_dir = state_dir / "pages"
    offset = 0
    # Only a full backfill resumes at its offset. An incremental offset counts rows in a result
    # set that shifts as DOL updates cases, so resuming could skip an updated case for good (the
    # watermark then moves past it). Restarting costs a few pages; staging dedups by case_id.
    if checkpoint.exists() and since is None:
        saved = json.loads(checkpoint.read_text())
        if saved.get("since") is None:
            offset = saved["offset"]
            # A durable checkpoint can outlive the data it points into: an incremental run's
            # offset counts rows past `since`, and that result set shifts as new rows arrive.
            LOGGER.warning(
                "resuming at offset %s (since=%s) from a checkpoint written at %s",
                offset,
                since or "full",
                saved.get("written_at", "unknown"),
            )

    pages = rows_fetched = 0
    while True:
        # A run ends on a short page. Any error, a 500 included, raises and keeps the
        # checkpoint: the API answers 500 past the end, but a run only gets there when the
        # row count is an exact multiple of page_size, and a silent stop would hide a fault.
        data = fetch_page(
            client, api_key=api_key, offset=offset, limit=page_size, since=since, sleep=sleep
        )
        if not data:
            break
        pages += 1
        rows_fetched += len(data)
        pages_dir.mkdir(exist_ok=True)
        # The content hash in the name means a re-fetched identical page keeps its name (COPY's
        # load history skips it), while changed data gets a new name and always loads.
        body = gzip.compress(json.dumps(data).encode(), mtime=0)
        digest = hashlib.sha256(body).hexdigest()[:12]
        prefix = f"whd_{_tag(since)}_{offset:08d}_"
        page = pages_dir / f"{prefix}{digest}.json.gz"
        # Drop older versions of this page, so a later bulk load can never pick up two versions
        # of one page in a single COPY, where loaded_at ties and the stale row could win.
        for stale in pages_dir.glob(f"{prefix}*.json.gz"):
            if stale != page:
                stale.unlink()
        _write_atomic(page, body)
        offset += len(data)
        _write_checkpoint(checkpoint, offset, since)
        if len(data) < page_size:
            break
        sleep(page_pause)

    checkpoint.unlink(missing_ok=True)
    return pages, rows_fetched


class Warehouse(Protocol):
    """The seam to the warehouse: Snowflake in production (`warehouse.Snowflake`), in memory in tests."""

    def watermark(self) -> str | None: ...

    def load(self, page_files: list[Path]) -> int:
        """Load the page files in one pass and return the rows newly loaded; skip files already loaded."""
        ...


@dataclass(frozen=True)
class Outcome:
    pages: int
    fetched: int
    loaded: int
    since: str | None

    @property
    def quiet(self) -> bool:
        """Nothing fetched and nothing left over to load: the scheduler can skip what follows."""
        return self.fetched == 0 and self.loaded == 0


def load_pending(warehouse: Warehouse, state_dir: Path) -> tuple[int, int]:
    """Load every page file in the state dir that the warehouse lacks; return (files, rows loaded)."""
    pages = sorted((state_dir / "pages").glob("whd_*.json.gz"))
    try:
        return len(pages), warehouse.load(pages)
    except Exception:
        LOGGER.error(
            "Loading failed; the %s page files are kept in %s/pages. "
            "Fix the cause, then run `pipeline load`.",
            len(pages),
            state_dir,
        )
        raise


def ingest(
    client: httpx.Client,
    warehouse: Warehouse,
    *,
    api_key: str,
    state_dir: Path,
    full: bool,
    page_pause: float = 3.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Outcome:
    """Fetch every record past the watermark into page files, then load them in one pass (ADR 0005).

    An interrupted run finishes first (`resolve_since`). Raises IngestError, after loading
    whatever was fetched before the failure, when the API fails or the load_dt filter is broken.
    """
    since = resolve_since(state_dir, full, warehouse.watermark)
    try:
        pages, fetched = run(
            client,
            api_key=api_key,
            state_dir=state_dir,
            since=since,
            sleep=sleep,
            page_pause=page_pause,
        )
        if since is not None and fetched == 0:
            # A broken filter or a renamed field also returns nothing; DOL loads about
            # quarterly, so no time threshold could tell that from a quiet stretch.
            newest = newest_load_dt(client, api_key=api_key, sleep=sleep)
            if newest > since:
                raise IngestError(
                    f"the load_dt filter matched nothing, but the API's newest load_dt "
                    f"{newest} is past the watermark {since}"
                )
    except IngestError:
        _, partial = load_pending(warehouse, state_dir)
        LOGGER.error("loaded %s rows fetched before the error", partial)
        raise
    # Every page on disk that the warehouse lacks, including pages from an earlier run that was
    # interrupted. The count can sit below or above `fetched`: COPY skips re-fetched identical
    # pages, and it also loads pages left by earlier runs.
    _, loaded = load_pending(warehouse, state_dir)
    return Outcome(pages, fetched, loaded, since)
