import io
import json
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from tasks.table_schema import fetch_rki, load_table_schema

ROOT = Path(__file__).parents[1]
BASE = "https://raw.githubusercontent.com/robert-koch-institut/"


def _rki_urls():
    datasets = yaml.safe_load((ROOT / "deploy/datasets.yaml").read_text(encoding="utf-8"))["datasets"]
    sources = [s for d in datasets.values() for s in d["parameters"].get("sources", [d["parameters"]])]
    return [s["source_url"] for s in sources if "robert-koch-institut" in s["source_url"]]


def _serve(files):
    def urlopen(url, timeout=None):
        assert timeout == 30
        if url not in files:
            raise OSError(f"not found: {url}")
        return io.BytesIO(json.dumps(files[url]).encode())
    return patch("tasks.table_schema.urlopen", urlopen)


def _repository(url, schema):
    """What the RKI repository of ``url`` serves: a datapackage.json and the schema file it names."""
    parts = url.split("robert-koch-institut/")[1].split("/")
    repo, rest = parts[0], parts[1:]
    if rest[0] == "raw":
        rest = rest[1:]
    if rest[:2] == ["refs", "heads"]:
        rest = rest[2:]
    branch, path = rest[0], "/".join(rest[1:])
    base = f"{BASE}{repo}/{branch}/"
    return {base + "datapackage.json": {"resources": [{"path": path.replace("%20", " "), "schema": "Metadaten/s.json"}]},
            base + "Metadaten/s.json": schema}


SCHEMA = {"fields": [{"name": "Meldewoche", "type": "string", "description": "Woche"}], "missingValues": ["NA"]}


@pytest.mark.parametrize("url", _rki_urls())
def test_fetch_rki_follows_the_datapackage_for_every_configured_url(url):
    with _serve(_repository(url, SCHEMA)):
        assert fetch_rki(url) == {**SCHEMA, "source": url, "language": "de"}


def test_fetch_rki_takes_an_inline_schema():
    url = BASE + "Repo/main/a.tsv"
    with _serve({BASE + "Repo/main/datapackage.json": {"resources": [{"path": "a.tsv", "schema": SCHEMA}]}}):
        assert fetch_rki(url)["fields"] == SCHEMA["fields"]


def test_fetch_rki_rejects_a_file_the_datapackage_does_not_list():
    url = BASE + "Repo/main/b.tsv"
    with _serve({BASE + "Repo/main/datapackage.json": {"resources": [{"path": "a.tsv", "schema": SCHEMA}]}}):
        with pytest.raises(ValueError):
            fetch_rki(url)


def test_fetch_rki_rejects_another_host():
    with pytest.raises(ValueError):
        fetch_rki("https://api.open-meteo.com/v1/forecast")


def test_load_table_schema():
    url = BASE + "Repo/main/a.tsv"
    with _serve(_repository(url, SCHEMA)):
        assert load_table_schema.fn("rki", url, "a")["language"] == "de"
    with _serve({}):
        assert load_table_schema.fn("rki", url, "a") is None
    assert load_table_schema.fn(None, url, "a") is None
