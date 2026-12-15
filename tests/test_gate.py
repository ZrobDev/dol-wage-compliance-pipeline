"""gate.yaml's denylist must hold at the repo root and in any folder below it.

The path gate matches repo-relative paths with Python's fnmatch, where "**/x" needs a slash
before x (so it misses the root) and "x/**" is anchored at the root (so it misses subfolders).
The paths below are written out, not derived from the denylist, so a dropped pattern fails.
"""

import fnmatch
from pathlib import Path

import pytest
import yaml

GATE = Path(__file__).resolve().parent.parent / "gate.yaml"

# Each path is covered by one denylist entry only, so no other pattern can hide a missing one.
PROTECTED = [
    ".env",
    ".env.local",
    "secrets/token.txt",
    "credentials/login.txt",
    "api_key.txt",
    "client_secret.txt",
    "snowflake.p8",
    "server.pem",
    ".terraform/providers.txt",
    "terraform.tfstate",
]


def denied(path: str) -> bool:
    denylist = yaml.safe_load(GATE.read_text())["denylist"]
    return any(fnmatch.fnmatch(path, pattern) for pattern in denylist)


@pytest.mark.parametrize("folder", ["", "sub/", "sub/deeper/"])
@pytest.mark.parametrize("path", PROTECTED)
def test_protected_path_is_denied_at_root_and_below(path: str, folder: str) -> None:
    assert denied(folder + path)


@pytest.mark.parametrize("path", ["README.md", "docs/notes.md"])
def test_ordinary_file_is_allowed(path: str) -> None:
    assert not denied(path)
