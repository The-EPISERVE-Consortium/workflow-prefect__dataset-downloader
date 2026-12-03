"""Shares of the circulating subtypes of a pathogen per country and week.

The collection ``circulating_subtypes`` downloads several sources, each in its own format. Each source
is turned into weekly counts with one adapter per *format* (not per virus), and the counts of all
sources are combined into one table:

    week_start  iso_year  iso_week  country  country_code  pathogen  subtype_system  subtype
    count  total  share  source

``total`` is the number of samples of the pathogen with a known subtype in that country and week, from
the same ``source`` and ``subtype_system``; ``share`` is ``count / total``. Sources that belong together
(e.g. the RSV-A and RSV-B files of Nextstrain) share their totals because they have the same
``pathogen``, ``subtype_system`` and ``source``. Counts of different sources are never added up.

A source names its adapter and options under ``derive`` in ``deploy/datasets.yaml``:

    derive:
      format: nextstrain_metadata
      pathogen: RSV
      subtype_column: clade
"""

import re

import pandas as pd
import pycountry

COLUMNS = [
    "week_start", "iso_year", "iso_week", "country", "country_code", "pathogen", "subtype_system", "subtype",
    "count", "total", "share", "source",
]
COUNT_COLUMNS = ["week_start", "country", "pathogen", "subtype_system", "subtype", "count", "source"]

# Names and codes pycountry does not know (or knows under another name).
_COUNTRY_ALIASES = {
    "kosovo": "XKX",
    "russia": "RUS",
    "turkey": "TUR",
    "palestine": "PSE",
}
_COUNTRY_NAMES = {"XKX": "Kosovo"}

# FluNet columns with subtyped or lineage-typed detections, and the subtype they count.
# Detections without a subtype (ANOTSUBTYPED, ANOTSUBTYPABLE, AOTHER_SUBTYPE, BNOTDETERMINED) are left out.
FLUNET_SUBTYPES = {
    "AH1N12009": "A(H1N1)pdm09",
    "AH1": "A(H1)",
    "AH3": "A(H3)",
    "AH5": "A(H5)",
    "AH7N9": "A(H7N9)",
    "BVIC_2DEL": "B/Victoria",
    "BVIC_3DEL": "B/Victoria",
    "BVIC_NODEL": "B/Victoria",
    "BVIC_DELUNK": "B/Victoria",
    "BYAM": "B/Yamagata",
}

_FULL_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


def country_code(name) -> str | None:
    """ISO 3166-1 alpha-3 code of a country name, or None when it is not a known country."""
    if not isinstance(name, str) or not name.strip():
        return None
    alias = _COUNTRY_ALIASES.get(name.strip().lower())
    if alias:
        return alias
    try:
        return pycountry.countries.lookup(name.strip()).alpha_3
    except LookupError:
        return None


def country_name(code) -> str | None:
    """Short English name of an ISO 3166-1 alpha-3 code, or None when the code is unknown."""
    if not isinstance(code, str):
        return None
    if code in _COUNTRY_NAMES:
        return _COUNTRY_NAMES[code]
    country = pycountry.countries.get(alpha_3=code)
    if country is None:
        return None
    return getattr(country, "common_name", None) or country.name


def _week_start(dates: pd.Series) -> pd.Series:
    """The Monday of the ISO week of each date (dates as datetime64)."""
    return (dates - pd.to_timedelta(dates.dt.weekday, unit="D")).dt.normalize()


def _required(options: dict, key: str) -> str:
    value = options.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"derive option {key!r} is required for format {options.get('format')!r}")
    return value


def nextstrain_counts(df: pd.DataFrame, options: dict) -> pd.DataFrame:
    """Nextstrain sequence counts (``location``, ``clade``, ``date``, ``sequences``), one row per day.

    Used for SARS-CoV-2 (``forecasts-ncov/open/nextstrain_clades/global.tsv.gz``).
    """
    pathogen = _required(options, "pathogen")
    dates = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce")
    out = pd.DataFrame({
        "week_start": _week_start(dates),
        "country": df["location"],
        "subtype": df["clade"].fillna("unassigned").astype(str),
        "count": pd.to_numeric(df["sequences"], errors="coerce").fillna(0),
    })
    out = out[out["week_start"].notna() & (out["count"] > 0)]
    out = out.assign(pathogen=pathogen, subtype_system=options.get("subtype_system", "nextstrain_clade"),
                     source=options.get("source", "nextstrain"))
    return _sum(out)


def nextstrain_metadata(df: pd.DataFrame, options: dict) -> pd.DataFrame:
    """Nextstrain sequence metadata, one row per sequence (``date``, ``country``, and the subtype column).

    Used for RSV-A and RSV-B (``rsv/a/metadata.tsv.gz``, ``rsv/b/metadata.tsv.gz``). Only sequences with
    a full collection date count; with a ``host`` column only human ones (``host`` option, default
    ``human``); with a ``dataUseTerms`` column only ``OPEN`` ones. A sequence without a subtype counts as
    ``subtype_fallback`` (e.g. ``A`` for the RSV-A file), or as ``unassigned``.
    """
    pathogen = _required(options, "pathogen")
    column = options.get("subtype_column", "clade")
    keep = df["date"].astype(str).str.fullmatch(_FULL_DATE.pattern)
    if "host" in df.columns and options.get("host", "human"):
        keep &= df["host"] == options.get("host", "human")
    if "dataUseTerms" in df.columns:
        keep &= df["dataUseTerms"] == "OPEN"
    df = df[keep]
    dates = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce")
    out = pd.DataFrame({
        "week_start": _week_start(dates),
        "country": df["country"],
        "subtype": df[column].fillna(options.get("subtype_fallback", "unassigned")).astype(str),
        "count": 1,
    })
    out = out[out["week_start"].notna() & out["country"].notna()]
    out = out.assign(pathogen=pathogen, subtype_system=options.get("subtype_system", "nextstrain_clade"),
                     source=options.get("source", "nextstrain"))
    return _sum(out)


def flunet(df: pd.DataFrame, options: dict) -> pd.DataFrame:
    """WHO FluNet (FluMart ``VIW_FNT``): weekly detections per country, one column per subtype.

    The rows of the different surveillance systems of a country and week (``ORIGIN_SOURCE``: sentinel,
    non-sentinel, not defined) are added up, as FluNet itself does. Only subtyped A and lineage-typed B
    detections count (``FLUNET_SUBTYPES``).
    """
    present = [c for c in FLUNET_SUBTYPES if c in df.columns]
    if not present:
        raise ValueError("FluNet data without any subtype column")
    long = df.melt(
        id_vars=["ISO_WEEKSTARTDATE", "COUNTRY_CODE", "COUNTRY_AREA_TERRITORY"], value_vars=present,
        var_name="column", value_name="count",
    )
    long["count"] = pd.to_numeric(long["count"], errors="coerce").fillna(0)
    long = long[long["count"] > 0]
    dates = pd.to_datetime(long["ISO_WEEKSTARTDATE"].astype(str).str[:10], format="%Y-%m-%d", errors="coerce")
    out = pd.DataFrame({
        "week_start": _week_start(dates),
        # Codes that are not ISO countries (e.g. SCG, or X09 for areas) keep FluNet's name.
        "country": [country_name(code) or name for code, name in zip(long["COUNTRY_CODE"], long["COUNTRY_AREA_TERRITORY"])],
        "subtype": long["column"].map(FLUNET_SUBTYPES),
        "count": long["count"],
    })
    out = out[out["week_start"].notna()]
    out = out.assign(pathogen=options.get("pathogen", "Influenza"),
                     subtype_system=options.get("subtype_system", "flunet_subtype"),
                     source=options.get("source", "who_flunet"))
    return _sum(out)


FORMATS = {
    "nextstrain_counts": nextstrain_counts,
    "nextstrain_metadata": nextstrain_metadata,
    "flunet": flunet,
}


def _sum(out: pd.DataFrame) -> pd.DataFrame:
    keys = [c for c in COUNT_COLUMNS if c != "count"]
    return out.groupby(keys, as_index=False, dropna=False)["count"].sum()[COUNT_COLUMNS]


def check_options(options) -> list[str]:
    """Problems of a source's ``derive`` options (empty when there are none)."""
    if not isinstance(options, dict):
        return [f"derive must be a mapping, got {options!r}"]
    fmt = options.get("format")
    if fmt not in FORMATS:
        return [f"derive.format must be one of {', '.join(sorted(FORMATS))}, got {fmt!r}"]
    problems = []
    if fmt != "flunet" and not (isinstance(options.get("pathogen"), str) and options["pathogen"].strip()):
        problems.append(f"derive.pathogen is required for format {fmt!r}")
    known = {"format", "pathogen", "subtype_system", "source", "subtype_column", "subtype_fallback", "host"}
    unknown = sorted(set(options) - known)
    if unknown:
        problems.append(f"unknown derive option(s): {', '.join(unknown)}")
    return problems


def counts(df: pd.DataFrame, options: dict) -> pd.DataFrame:
    """Weekly counts of one source (columns ``COUNT_COLUMNS``), with the adapter its ``format`` names."""
    problems = check_options(options)
    if problems:
        raise ValueError("; ".join(problems))
    return FORMATS[options["format"]](df, options)


def shares(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """Combine the weekly counts of all sources into the table described in the module docstring."""
    frames = [f for f in frames if len(f)]
    if not frames:
        return pd.DataFrame({c: pd.Series(dtype="object") for c in COLUMNS})
    df = pd.concat(frames, ignore_index=True)
    codes = df["country"].map(country_code)
    df["country"] = [country_name(code) or name for code, name in zip(codes, df["country"])]
    df["country_code"] = codes
    df = _sum_with_codes(df)
    groups = ["week_start", "country", "pathogen", "subtype_system", "source"]
    df["total"] = df.groupby(groups, dropna=False)["count"].transform("sum")
    df["share"] = (df["count"] / df["total"]).round(4)
    iso = df["week_start"].dt.isocalendar()
    df["iso_year"] = iso["year"].astype("int64")
    df["iso_week"] = iso["week"].astype("int64")
    df["week_start"] = df["week_start"].dt.date
    df["count"] = df["count"].astype("int64")
    df["total"] = df["total"].astype("int64")
    df = df.sort_values(["pathogen", "country", "week_start", "source", "count"], ascending=[True, True, True, True, False])
    return df[COLUMNS].reset_index(drop=True)


def _sum_with_codes(df: pd.DataFrame) -> pd.DataFrame:
    """Add up rows that became the same after the country names were unified."""
    keys = ["week_start", "country", "country_code", "pathogen", "subtype_system", "subtype", "source"]
    return df.groupby(keys, as_index=False, dropna=False)["count"].sum()
