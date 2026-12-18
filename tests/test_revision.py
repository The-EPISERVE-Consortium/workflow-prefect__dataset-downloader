"""Every record names the commit of the code that wrote it."""

import subprocess
from unittest.mock import patch

import pytest

from tasks import _revision
from tasks.create_fdo_metadata import create_fdo_metadata

COMMIT = "c" * 40


@pytest.fixture(autouse=True)
def fresh_cache():
    _revision.code_revision.cache_clear()
    yield
    _revision.code_revision.cache_clear()


def _record() -> dict:
    return create_fdo_metadata.fn("flu", "https://example.org/a.tsv", "flu/a.tsv")


def test_record_names_the_code_commit():
    with patch.object(_revision.subprocess, "run") as run:
        run.return_value.stdout = COMMIT + "\n"
        agent = _record()["provenance"]["prov:wasAssociatedWith"]
    assert agent["schema:softwareVersion"] == COMMIT
    assert agent["@id"].endswith(f"/tree/{COMMIT}")


@pytest.mark.parametrize("error", [OSError("no git"), subprocess.CalledProcessError(128, "git")])
def test_record_without_a_readable_commit(error):
    with patch.object(_revision.subprocess, "run", side_effect=error):
        assert "prov:wasAssociatedWith" not in _record()["provenance"]
