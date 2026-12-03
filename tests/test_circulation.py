"""Unit tests for tasks/circulation.py."""

import datetime as dt

import pandas as pd
import pytest

from tasks.circulation import COLUMNS, check_options, counts, country_code, shares

SARS = pd.DataFrame({
    "location": ["Germany", "Germany", "Germany", "USA"],
    "clade": ["25C", "25C", "26F", "25C"],
    "date": ["2026-11-09", "2026-11-15", "2026-11-10", "2026-11-11"],  # Mon, Sun, Tue of ISO week 46
    "sequences": [3, 1, 4, 2],
})

FLUNET = pd.DataFrame({
    "COUNTRY_CODE": ["DEU", "DEU", "SCG"],
    "COUNTRY_AREA_TERRITORY": ["Germany", "Germany", "Serbia and Montenegro"],
    "ISO_WEEKSTARTDATE": ["2026-09-28", "2026-09-28", "2005-01-03"],
    "ORIGIN_SOURCE": ["SENTINEL", "NONSENTINEL", "NOTDEFINED"],
    "AH1N12009": [2, 0, None],
    "AH3": [1, 1, 5],
    "ANOTSUBTYPED": [7, 7, 7],
    "BVIC_2DEL": [1, None, None],
    "BVIC_NODEL": [None, 1, None],
    "BYAM": [None, None, None],
})


def _rsv(rows):
    return pd.DataFrame(rows, columns=["date", "country", "clade", "host", "dataUseTerms"])


def _row(table, **match):
    found = table
    for key, value in match.items():
        found = found[found[key] == value]
    assert len(found) == 1, found
    return found.iloc[0]


def test_nextstrain_counts_are_summed_to_iso_weeks():
    table = shares([counts(SARS, {"format": "nextstrain_counts", "pathogen": "SARS-CoV-2"})])

    row = _row(table, country="Germany", subtype="25C")
    assert (row["week_start"], row["iso_year"], row["iso_week"]) == (dt.date(2026, 11, 9), 2026, 46)
    assert (row["count"], row["total"], row["share"]) == (4, 8, 0.5)
    assert row["subtype_system"] == "nextstrain_clade" and row["source"] == "nextstrain"
    assert row["country_code"] == "DEU"
    assert list(table.columns) == COLUMNS


def test_country_names_are_unified_across_sources():
    table = shares([counts(SARS, {"format": "nextstrain_counts", "pathogen": "SARS-CoV-2"})])

    row = _row(table, country_code="USA")
    assert row["country"] == "United States"


def test_flunet_adds_up_surveillance_systems_and_lineages_and_leaves_out_untyped():
    table = shares([counts(FLUNET, {"format": "flunet"})])
    de = table[table["country"] == "Germany"]

    assert dict(zip(de["subtype"], de["count"])) == {"A(H1N1)pdm09": 2, "A(H3)": 2, "B/Victoria": 2}
    assert set(de["total"]) == {6}
    assert set(de["pathogen"]) == {"Influenza"} and set(de["source"]) == {"who_flunet"}


def test_flunet_country_without_iso_code_keeps_its_name():
    table = shares([counts(FLUNET, {"format": "flunet"})])

    row = _row(table, country="Serbia and Montenegro")
    assert pd.isna(row["country_code"]) and row["count"] == 5


def test_rsv_files_share_one_total_and_filter_sequences():
    a = _rsv([
        ["2025-01-20", "Germany", "A.D.1", "human", "OPEN"],
        ["2025-01-21", "Germany", None, "human", "OPEN"],          # no clade: counts as A
        ["2025-XX-XX", "Germany", "A.D.1", "human", "OPEN"],       # no full date: left out
        ["2025-01-21", "Germany", "A.D.1", "pangolins", "OPEN"],   # not human: left out
        ["2025-01-21", "Germany", "A.D.1", "human", "RESTRICTED"],  # not open: left out
    ])
    b = _rsv([["2025-01-22", "Germany", "B.D.E.1", "human", "OPEN"]])
    options = {"format": "nextstrain_metadata", "pathogen": "RSV"}

    table = shares([counts(a, {**options, "subtype_fallback": "A"}), counts(b, {**options, "subtype_fallback": "B"})])

    assert dict(zip(table["subtype"], table["count"])) == {"A.D.1": 1, "A": 1, "B.D.E.1": 1}
    assert set(table["total"]) == {3}


def test_sources_are_never_added_together():
    flu_seq = pd.DataFrame({"location": ["Germany"], "clade": ["J.2"], "date": ["2026-09-28"], "sequences": [10]})
    table = shares([
        counts(FLUNET, {"format": "flunet"}),
        counts(flu_seq, {"format": "nextstrain_counts", "pathogen": "Influenza"}),
    ])
    de = table[table["country"] == "Germany"]

    assert dict(zip(de["source"], de["total"])) == {"who_flunet": 6, "nextstrain": 10}


def test_no_frames_give_an_empty_table_with_the_columns():
    assert list(shares([]).columns) == COLUMNS


@pytest.mark.parametrize("options, message", [
    ({"format": "genbank"}, "derive.format must be one of"),
    ({"format": "nextstrain_counts"}, "derive.pathogen is required"),
    ({"format": "flunet", "colour": "red"}, "unknown derive option(s): colour"),
    ("flunet", "derive must be a mapping"),
])
def test_bad_options_are_reported(options, message):
    assert message in "; ".join(check_options(options))
    if isinstance(options, dict):
        with pytest.raises(ValueError, match="derive"):
            counts(SARS, options)


@pytest.mark.parametrize("name, code", [("Germany", "DEU"), ("USA", "USA"), ("Russia", "RUS"), ("Turkey", "TUR"),
                                        ("Kosovo", "XKX"), ("Atlantis", None), (None, None)])
def test_country_code(name, code):
    assert country_code(name) == code
