import io
import json
from importlib import resources
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from episerve_specs import validate

from tasks.table_schema import fetch_rki, fetch_who, load_table_schema, read_file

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


WHO_META = "https://xmart-api-public.who.int/FLUMART/VIW_FLU_METADATA?$format=json"


def _who_row(table, field, datatype="string", description="D", comments=None):
    return {"TableName": table, "FieldName": field, "DataType": datatype, "Description": description,
            "Comments": comments}


def test_fetch_who_keeps_only_its_table():
    rows = [_who_row("VIW_FNT", "WHOREGION", comments="see x"), _who_row("VIW_FNT", "ISO_SDATE", "date"),
            _who_row("VIW_FNT", "N", "integer"), _who_row("VIW_FNT", "Z", "odd", description=None),
            _who_row("VIW_FID_EPI", "OTHER")]
    url = "https://xmart-api-public.who.int/FLUMART/VIW_FNT?$format=csv"
    with _serve({WHO_META: {"value": rows}}):
        schema = fetch_who(url)
    assert (schema["language"], schema["source"]) == ("en", WHO_META)
    assert schema["fields"] == [
        {"name": "WHOREGION", "type": "string", "description": "D see x"},
        {"name": "ISO_SDATE", "type": "date", "description": "D"},
        {"name": "N", "type": "integer", "description": "D"},
        {"name": "Z", "type": "any"}]


def test_fetch_who_rejects_a_table_without_metadata():
    with _serve({WHO_META: {"value": []}}), pytest.raises(ValueError):
        fetch_who("https://xmart-api-public.who.int/FLUMART/VIW_FNT?$format=csv")


SCHEMA_FILES = sorted((ROOT / "schemas").glob("*.json"))


def test_the_schema_files_exist():
    assert {p.stem for p in SCHEMA_FILES} == {
        "weather_berlin_daily", "weather_berlin_hourly", "circulating_subtypes", "nextstrain_sarscov2_clade_counts"}


@pytest.mark.parametrize("path", SCHEMA_FILES, ids=lambda p: p.stem)
def test_schema_files_pass_the_spec_and_describe_every_column(path):
    schema = read_file(path.stem)
    example = resources.files("episerve_specs.specs.fdo").joinpath("examples/processed-dataset.json")
    fdo = json.loads(example.read_text(encoding="utf-8"))
    fdo["kernel"]["fdo:hasComponent"][0]["tableSchema"] = schema
    assert validate(fdo).errors == []
    assert schema["language"] == "en" and schema["source"] == f"schemas/{path.name}"
    assert all(f["description"] for f in schema["fields"])


def test_load_table_schema_reads_a_file():
    assert load_table_schema.fn("file", "https://x", "weather_berlin_daily")["language"] == "en"
    assert load_table_schema.fn("file", "https://x", "no_such_file") is None
