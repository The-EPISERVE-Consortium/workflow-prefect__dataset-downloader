"""The publisher's column descriptions of a source file, as a Frictionless Table Schema.

This module only fetches them. Matching them to the columns of the written file is
``episerve_specs.component_table_schema``.
"""

import json
import re
from pathlib import Path
from urllib.parse import quote, unquote
from urllib.request import urlopen

from prefect import task

from tasks._logging import get_logger

_TIMEOUT = 30
_SCHEMA_DIR = Path(__file__).resolve().parents[1] / "schemas"
_WHO_METADATA = "https://xmart-api-public.who.int/FLUMART/VIW_FLU_METADATA?$format=json"
_WHO_TABLE = re.compile(r"/FLUMART/(VIW_[A-Z0-9_]+)")
_WHO_TYPES = {"string", "integer", "date"}
_RKI_FILE = re.compile(
    r"https://(?:raw\.githubusercontent\.com/robert-koch-institut/(?P<repo>[^/]+)"
    r"|github\.com/robert-koch-institut/(?P<web_repo>[^/]+)/raw)"
    r"/(?:refs/heads/)?(?P<branch>[^/]+)/(?P<path>[^?]+)"
)


def _get_json(url: str):
    with urlopen(url, timeout=_TIMEOUT) as response:
        return json.loads(response.read().decode("utf-8-sig"))


def fetch_rki(source_url: str) -> dict:
    """The table schema an RKI repository publishes for one of its files.

    Every RKI data repository has a ``datapackage.json`` that names a schema per file.

    Args:
        source_url: URL of the data file in a repository of ``robert-koch-institut``.

    Returns:
        The table schema, with ``source`` (``source_url``) and ``language`` ``de``.

    Raises:
        ValueError: The URL is not such a file, or the datapackage does not list it with a schema.
    """
    match = _RKI_FILE.fullmatch(source_url)
    if not match:
        raise ValueError(f"not a file of an RKI repository: {source_url}")
    repo = match["repo"] or match["web_repo"]
    base = f"https://raw.githubusercontent.com/robert-koch-institut/{repo}/{match['branch']}/"
    path = unquote(match["path"])
    package = _get_json(base + "datapackage.json")
    schema = next((r.get("schema") for r in package.get("resources", []) if r.get("path") == path), None)
    if isinstance(schema, str):
        schema = _get_json(base + quote(schema))
    if not isinstance(schema, dict):
        raise ValueError(f"datapackage.json of {repo} has no schema for {path}")
    return {**schema, "source": source_url, "language": "de"}


def fetch_who(source_url: str) -> dict:
    """The column descriptions WHO's FluMart API publishes for the table of ``source_url``.

    Returns:
        The table schema, with ``source`` (the metadata view) and ``language`` ``en``.

    Raises:
        ValueError: The URL names no FluMart table, or the metadata view does not describe it.
    """
    match = _WHO_TABLE.search(source_url)
    if not match:
        raise ValueError(f"not a FluMart table: {source_url}")
    fields = []
    for row in _get_json(_WHO_METADATA)["value"]:
        if row.get("TableName") != match[1]:
            continue
        datatype = row.get("DataType")
        field = {"name": row["FieldName"], "type": datatype if datatype in _WHO_TYPES else "any"}
        description = " ".join(part for part in (row.get("Description"), row.get("Comments")) if part)
        if description:
            field["description"] = description
        fields.append(field)
    if not fields:
        raise ValueError(f"WHO describes no columns of {match[1]}")
    return {"fields": fields, "source": _WHO_METADATA, "language": "en"}


def read_file(name: str) -> dict:
    """The hand-written schema ``schemas/<name>.json`` of this repository.

    Raises:
        OSError: There is no such file.
    """
    return json.loads((_SCHEMA_DIR / f"{name}.json").read_text(encoding="utf-8"))


def schema_file_exists(name: str) -> bool:
    """Whether ``schemas/<name>.json`` exists."""
    return (_SCHEMA_DIR / f"{name}.json").is_file()


@task
def load_table_schema(kind: str | None, source_url: str, name: str) -> dict | None:
    """The publisher's schema of one source, or None. A problem never stops the download.

    Args:
        kind: ``table_schema`` of the dataset or source in ``datasets.yaml``; None for no schema.
        source_url: URL of the source file.
        name: Dataset key or component name (names the schema file of ``kind`` ``file``).

    Returns:
        The publisher's table schema, or None when ``kind`` is None or it cannot be read.
    """
    if not kind:
        return None
    try:
        if kind == "rki":
            return fetch_rki(source_url)
        if kind == "who":
            return fetch_who(source_url)
        if kind == "file":
            return read_file(name)
        raise ValueError(f"unknown table_schema {kind!r}")
    except Exception as exc:
        get_logger(__name__).warning("No column descriptions for %s: %s", name, exc)
        return None
