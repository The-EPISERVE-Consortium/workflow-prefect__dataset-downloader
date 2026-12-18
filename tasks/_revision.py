"""The commit of the downloader code that is running, for the records it writes."""

import re
import subprocess
from functools import lru_cache
from pathlib import Path

REPOSITORY_URL = "https://github.com/The-EPISERVE-Consortium/workflow-prefect__dataset-downloader"


@lru_cache(maxsize=1)
def code_revision() -> str | None:
    """The git commit of this checkout, or None when it cannot be read. Prefect runs flows from a clone."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=Path(__file__).parent, capture_output=True, text=True,
            timeout=10, check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    revision = result.stdout.strip()
    return revision if re.fullmatch(r"[0-9a-f]{40,64}", revision) else None


def software_agent() -> dict:
    """The provenance entry naming the code that wrote a record; empty when its commit is unknown."""
    revision = code_revision()
    if not revision:
        return {}
    return {"prov:wasAssociatedWith": {
        "@id": f"{REPOSITORY_URL}/tree/{revision}",
        "@type": "prov:SoftwareAgent",
        "schema:name": "workflow-prefect__dataset-downloader",
        "schema:softwareVersion": revision,
    }}
