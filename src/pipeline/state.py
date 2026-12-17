"""Where the ingest checkpoint and page files live, and who may write them.

On the laptop the state dir is `./state`, created on first use. Under Airflow it is a mounted
volume named by PIPELINE_STATE_DIR. That path must already exist and carry the volume marker file:
creating it would silently put
the checkpoint in the container's writable layer, which vanishes when the container is recreated,
and an interrupted backfill would then restart from the watermark.
"""

import fcntl
import gzip
import hashlib
import json
import logging
import os
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

LOGGER = logging.getLogger(__name__)

ENV_VAR = "PIPELINE_STATE_DIR"
DEFAULT = Path("state")
# Outside the `whd_*.json.gz` page glob, so a load never picks it up.
LOCK_NAME = ".pipeline.lock"
# Written once by the host setup onto the mounted volume (infra/airflow/README.md). A directory
# that a container runtime created for a missing bind mount is empty, so it lacks this file.
MARKER_NAME = ".whd-state-volume"
EXIT_BAD_STATE_DIR = 4
EXIT_LOCKED = 3


class StateDirError(RuntimeError):
    exit_code = EXIT_BAD_STATE_DIR


class StateDirLocked(StateDirError):
    exit_code = EXIT_LOCKED


def _resolve(flag: Path | None) -> Path:
    """The --state-dir flag wins, then PIPELINE_STATE_DIR, then ./state."""
    if flag is not None:
        flag.mkdir(parents=True, exist_ok=True)
        return flag
    configured = os.environ.get(ENV_VAR)
    if configured is None:
        DEFAULT.mkdir(parents=True, exist_ok=True)
        return DEFAULT
    if not configured.strip():
        # Compose turns `${PIPELINE_STATE_DIR}` into "" when the variable is missing; falling
        # back to ./state would put the checkpoint in the container's writable layer.
        raise StateDirError(f"{ENV_VAR} is set but empty")
    path = Path(configured)
    if not path.is_absolute():
        # A task's working directory is not the repo, so a relative path lands somewhere else.
        raise StateDirError(f"{ENV_VAR} must be an absolute path, got {configured!r}")
    if not path.is_dir():
        raise StateDirError(f"{ENV_VAR}={configured} does not exist; mount the state volume there")
    if not (path / MARKER_NAME).is_file():
        # Some runtimes (Podman, and Docker with short-syntax binds) create a missing bind
        # source as an empty directory, so "the directory exists" proves nothing on its own.
        raise StateDirError(
            f"{ENV_VAR}={configured} has no {MARKER_NAME}; it is not the provisioned state volume"
        )
    if not os.access(path, os.W_OK | os.X_OK):
        raise StateDirError(f"{ENV_VAR}={configured} is not writable by this user")
    return path


@contextmanager
def _lock(state_dir: Path) -> Iterator[None]:
    """Hold a non-blocking lock on the state dir for the whole command.

    Two writers would overwrite each other's checkpoint and unlink each other's pages. The lock
    is released by the kernel when the process dies, so a killed task never leaves it stuck.
    """
    with (state_dir / LOCK_NAME).open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise StateDirLocked(
                f"another pipeline command holds {state_dir / LOCK_NAME}; wait for it to finish"
            ) from None
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


@contextmanager
def open(flag: Path | None) -> Iterator["StateDir"]:
    """Resolve the state dir (see `_resolve`) and hold its lock for the whole command."""
    path = _resolve(flag)
    with _lock(path):
        yield StateDir(path)


CHECKPOINT_NAME = "whd_checkpoint.json"
PAGES = "pages"
PAGE_GLOB = "whd_*.json.gz"


def _write_atomic(path: Path, body: bytes) -> None:
    # The temporary name sits outside the page glob, so a load never reads a page that a killed
    # task left half-written.
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(body)
    os.replace(temporary, path)


def _tag(since: str | None) -> str:
    return "full" if since is None else re.sub(r"[^A-Za-z0-9]", "-", since)


@dataclass(frozen=True)
class StateDir:
    """The checkpoint and the page files of one state directory (ADR 0004).

    The file names and the checkpoint's JSON are what the provisioned volume already holds;
    changing them would strand an interrupted run.
    """

    path: Path

    @property
    def _checkpoint(self) -> Path:
        return self.path / CHECKPOINT_NAME

    def resume(self, full: bool, watermark: Callable[[], str | None]) -> tuple[str | None, int]:
        """Where this run starts: (since, offset).

        An interrupted run finishes first: its checkpoint's `since` wins over the watermark, or a
        partial backfill's rows would turn the next run incremental and skip every older case.
        Only a full run resumes at its offset. An incremental offset counts rows in a result set
        that shifts as DOL updates cases, so resuming could skip an updated case for good;
        restarting costs a few pages, and staging dedups by case_id. `watermark` is called only
        when no checkpoint decides the run.
        """
        saved = json.loads(self._checkpoint.read_text()) if self._checkpoint.exists() else None
        if full:
            since = None
        elif saved is not None:
            since = saved.get("since")
        else:
            since = watermark()
        if since is None and saved is not None and saved.get("since") is None:
            LOGGER.warning(
                "resuming at offset %s (since=full) from a checkpoint written at %s",
                saved["offset"],
                saved.get("written_at", "unknown"),
            )
            return None, saved["offset"]
        return since, 0

    def write_page(self, since: str | None, offset: int, rows: list[dict]) -> Path:
        """Write one API page as a page file and return its path.

        The content hash in the name means a re-fetched identical page keeps its name (COPY's load
        history skips it), while changed data gets a new name and always loads. Older versions of
        the same page are removed, so one COPY never sees two versions of a page, where loaded_at
        ties and the stale row could win.
        """
        pages = self.path / PAGES
        pages.mkdir(parents=True, exist_ok=True)
        body = gzip.compress(json.dumps(rows).encode(), mtime=0)
        prefix = f"whd_{_tag(since)}_{offset:08d}_"
        page = pages / f"{prefix}{hashlib.sha256(body).hexdigest()[:12]}.json.gz"
        for stale in pages.glob(f"{prefix}*.json.gz"):
            if stale != page:
                stale.unlink()
        _write_atomic(page, body)
        return page

    def advance(self, offset: int, since: str | None) -> None:
        """Record that every row before `offset` is on disk."""
        written_at = datetime.now(UTC).isoformat(timespec="seconds")
        body = {"offset": offset, "since": since, "written_at": written_at}
        _write_atomic(self._checkpoint, json.dumps(body).encode())

    def finish(self) -> None:
        """The run reached the end of the data: nothing is left to resume."""
        self._checkpoint.unlink(missing_ok=True)

    @property
    def warehouse(self) -> Path:
        """The DuckDB file (ADR 0006). It sits on the same durable volume as the page files."""
        return self.path / "warehouse" / "whd.duckdb"

    def pending(self) -> list[Path]:
        """Every page file on disk, sorted; the warehouse skips those it has already loaded."""
        return sorted((self.path / PAGES).glob(PAGE_GLOB))
