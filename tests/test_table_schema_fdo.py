"""The column descriptions reach the processed FDOs, matched to the Parquet files that are written."""

import io
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow.parquet as pq
import pytest

from deploy.deploy_registry import _load_registry, check_registry
from flow.dataset_flow import run_dataset
from tasks.convert_to_parquet import convert_to_parquet, previous_table_schemas, write_parquet_component
from tasks.create_fdo_metadata import create_collection_fdo, create_fdo_metadata

URL = "https://example.com/cases.tsv"
DF = pd.DataFrame({"week": ["2024-W01"], "count": [3]})
RAW = {"language": "de", "fields": [{"name": "week", "type": "string", "description": "Woche"}]}
PREVIOUS = {"fields": [{"name": "week", "type": "string", "description": "old"}, {"name": "count", "type": "integer"}]}


def _repo():
    repo, uploads = MagicMock(), {}
    branch = repo.branch.return_value
    branch.uncommitted.return_value = []
    branch.object.side_effect = lambda path: MagicMock(
        upload=lambda data, **kw: uploads.__setitem__(path, data))
    return repo, uploads


def _written(uploads):
    fdo = json.loads(next(v for k, v in uploads.items() if k.endswith(".fdo.json")))
    parquet = next(v for k, v in uploads.items() if k.endswith(".parquet"))
    return fdo["kernel"]["fdo:hasComponent"][0], pq.read_schema(io.BytesIO(parquet))


def _fdo():
    return create_fdo_metadata.fn("cases", URL, "incidence/covid/X__cases.tsv")


def _convert(df=DF, **kwargs):
    repo, uploads = _repo()
    with patch("tasks.convert_to_parquet._get_lakefs_repository", return_value=repo):
        convert_to_parquet.fn(df, _fdo(), URL, "data-processed", **kwargs)
    return _written(uploads)


def test_convert_to_parquet_writes_table_schema():
    component, parquet = _convert(table_schema=RAW)
    fields = component["tableSchema"]["fields"]
    assert [f["name"] for f in fields] == parquet.names == ["week", "count"]
    assert [f["type"] for f in fields] == ["string", "integer"]
    assert fields[0]["description"] == "Woche"


def test_convert_to_parquet_without_schema_has_no_key():
    assert "tableSchema" not in _convert()[0]


def test_collection_fdo_copies_table_schema_per_component(tmp_path):
    described = write_parquet_component.fn(DF, "https://x/a.tsv", str(tmp_path), table_schema=RAW)
    plain = write_parquet_component.fn(DF, "https://x/b.tsv", str(tmp_path))
    fdo = create_collection_fdo.fn("cases", [_fdo()], [described, plain], "data-processed", "main", "seed")
    components = fdo["kernel"]["fdo:hasComponent"]
    assert components[0]["tableSchema"]["fields"][1] == {"name": "count", "type": "integer"}
    assert "tableSchema" not in components[1]


def test_previous_table_schemas_reads_the_committed_record():
    repo = MagicMock()
    record = {"kernel": {"fdo:hasComponent": [{"componentId": "a.parquet", "tableSchema": PREVIOUS},
                                              {"componentId": "b.parquet"}]}}
    repo.branch.return_value.head.id = "abc"
    repo.ref.return_value.object.return_value.reader.return_value.__enter__.return_value.read.return_value = \
        json.dumps(record)
    with patch("tasks.convert_to_parquet._get_lakefs_repository", return_value=repo):
        assert previous_table_schemas("data-processed", "main", "Q1234567890123") == {"a.parquet": PREVIOUS}
    repo.ref.assert_called_once_with("abc")
    with patch("tasks.convert_to_parquet._get_lakefs_repository", side_effect=OSError):
        assert previous_table_schemas("data-processed", "main", "Q1234567890123") == {}


@pytest.mark.parametrize("df,kept", [(DF, True), (DF.rename(columns={"count": "n"}), False)])
def test_failed_fetch_keeps_previous_schema_only_if_columns_match(df, kept):
    repo, uploads = _repo()
    with (patch("flow.dataset_flow.download_file"),
          patch("flow.dataset_flow.resolve_source_changed_at", return_value="2026-06-01T00:00:00Z"),
          patch("flow.dataset_flow.create_fdo_metadata", return_value=_fdo()),
          patch("flow.dataset_flow.commit_to_lakefs"),
          patch("flow.dataset_flow.parse_dataset", return_value=df),
          patch("flow.dataset_flow.store_to_mariadb"),
          patch("flow.dataset_flow.load_table_schema", return_value=None),
          patch("flow.dataset_flow.previous_table_schemas", return_value={"cases.parquet": PREVIOUS}),
          patch("flow.dataset_flow.convert_to_parquet", convert_to_parquet.fn),
          patch("tasks.convert_to_parquet._get_lakefs_repository", return_value=repo)):
        run_dataset.fn("cases", URL, "data-raw", "main", "incidence/covid/X__cases.tsv", "m", "cases", "db",
                       "data-processed", table_schema="rki")
    component = _written(uploads)[0]
    assert (component.get("tableSchema") == PREVIOUS) is kept and ("tableSchema" in component) is kept


@pytest.mark.parametrize("key", ["grippeweb", "circulating_subtypes"])
def test_registry_rejects_unknown_table_schema(key):
    defaults, datasets = _load_registry()
    parameters = datasets[key]["parameters"]
    target = parameters["sources"][0] if "sources" in parameters else parameters
    target["table_schema"] = "xyz"
    with pytest.raises(ValueError, match="table_schema"):
        check_registry(defaults, datasets)


def test_every_source_declares_the_schema_of_its_publisher():
    for dataset in _load_registry()[1].values():
        for source in dataset["parameters"].get("sources", [dataset["parameters"]]):
            url, kind = source["source_url"], source.get("table_schema")
            if "robert-koch-institut" in url:
                assert kind == "rki", url
            elif "xmart-api-public.who.int" in url:
                assert kind == "who", url
            elif "open-meteo" in url or "nextstrain_clades" in url:
                assert kind == "file", url
            else:
                assert kind is None, url


def test_every_file_schema_of_the_registry_exists():
    for key, dataset in _load_registry()[1].items():
        for source in dataset["parameters"].get("sources", [dataset["parameters"]]):
            if source.get("table_schema") == "file":
                name = source.get("component_name") or key
                assert (Path(__file__).parents[1] / "schemas" / f"{name}.json").exists(), name
