# workflow-prefect__dataset-downloader

Prefect 3 workflow that downloads epidemiological datasets from public sources (RKI GitHub repos, the WHO FluMart API, Open-Meteo API, Nextstrain), publishes them to lakeFS with FDO metadata sidecars, converts them to Parquet in `data-processed`, and loads them into MariaDB. Most datasets are one source file; a dataset can also consist of several source files (see [Datasets with several source files](#datasets-with-several-source-files)). Dataset-specific parameters live in `deploy/datasets.yaml`.

## Structure

| Path | Purpose |
|---|---|
| `flow/dataset_flow.py` | Generic Prefect flow for a dataset of one source file (`run_dataset`) |
| `flow/collection_flow.py` | Prefect flow for a dataset of several source files (`run_dataset_collection`) |
| `tasks/*.py` | Individual Prefect tasks |
| `tasks/circulation.py` | Weekly shares of circulating subtypes, derived from the sources of `circulating_subtypes` |
| `deploy/__main__.py` | Package entrypoint for `python -m deploy` |
| `deploy/deployer.py` | Argument parsing for deployment commands |
| `deploy/deploy_registry.py` | YAML-backed Prefect deployment helper |
| `deploy/datasets.yaml` | Dataset-specific deployment parameters |
| `tests/` | Unit tests (pytest) |
| `Dockerfile` | Image based on `prefecthq/prefect:3.7.1-python3.11`, pulled from the `mirror.gcr.io` mirror of Docker Hub (CI runners hit Docker Hub's anonymous pull limit) |

## Run locally

```bash
pip install -r requirements.txt
pytest tests/
```

Run the generic flow directly by supplying all required parameters from Python. The deployment registry in `deploy/datasets.yaml` shows the full parameter set for each dataset.

## Deploy

Deploy one dataset by key:

```bash
PREFECT_API_URL=https://<your-prefect-server>/api python -m deploy grippeweb
```

Deploy all enabled datasets from `deploy/datasets.yaml`:

```bash
PREFECT_API_URL=https://<your-prefect-server>/api python -m deploy --all
```

Add or change deployments by editing `deploy/datasets.yaml`. Every entry needs `display_name`,
`description`, `license_id` (a CKAN licence list value, e.g. `cc-by`) and `attribution` (a free-text
credit line): the catalog shows them, and `license_id` and `attribution` are written into the FDO
profile. Optional `qid_seed` overrides the string hashed into the dataset's QID: it is needed when the
source URL filename is not unique (the two Open-Meteo weather endpoints both resolve to `forecast`) or
when two entries have a file of the same name.

`pytest` checks the whole registry (`check_registry` in `deploy/deploy_registry.py`), so a mistake
fails on the pull request, not at the deploy:

- required fields and parameters are present, the cron expression is valid, no key or parameter
  name is misspelled (an unknown one is an error);
- the key is lowercase with underscores, `deployment_name` is `download__<key>`, `mariadb_table` is
  the key (for a collection: the key or the key plus `_<name>`);
- `source_url` is an `https://` URL and `lakefs_object_path` is
  `<category>[/<subcategory>]/<PROVIDER>__<name>.<csv|tsv>` with a category from `CATEGORIES` (a new
  category is added there, in the pull request that needs it);
- no two entries would get the same QID.

The schedule is set with `schedule`, a cron expression in Europe/Berlin time. `defaults:` sets it to
`"0 1 * * *"` (every night at 01:00), so datasets run nightly unless an entry overrides it, either as a
sibling of `deployment_name` or under `parameters:` (e.g. `schedule: "0 3 1 * *"` for the first of the
month). `schedule: none` (or an empty `schedule:`) deploys the dataset without a schedule, for manual runs; leaving the key out falls back to the default. The
former `run_daily` flag was replaced by `schedule`. Note that deploying with `none` does not remove a
schedule that an already deployed dataset has; that has to be done in Prefect.

## Code version in the records

Every FDO names the code that wrote it: `provenance.prov:wasAssociatedWith` with the git commit of this repository (`schema:softwareVersion`, `tasks/_revision.py`). Prefect runs the flows from a clone, so this is the commit that actually ran. The entry is left out if the commit cannot be read.

## Datasets with several source files

A dataset can consist of several source files that are published as **one** dataset (one QID, one
CKAN entry with one resource per file), for example the adult and children files of the RKI
KV-Impfsurveillance. Such an entry has a `sources:` list under `parameters:` instead of the
single-file parameters `source_url`, `lakefs_object_path` and `mariadb_table`; mixing both is rejected.
The registry deploys it with `run_dataset_collection` (`flow/collection_flow.py`).

```yaml
  kvis_vaccination_rates:
    enabled: true
    display_name: Routine Vaccination Rates in Germany (KV-Impfsurveillance)
    description: ...
    license_id: cc-by
    attribution: "..."
    qid_seed: kvis_vaccination_rates                 # required: the QID of the combined dataset
    dataset_url: https://github.com/robert-koch-institut/...   # optional page of the dataset as a whole
    schedule: "0 3 * * 1"                            # weekly (Mondays 03:00)
    deployment_name: download__kvis_vaccination_rates
    parameters:
      sources:
        - name: kvis_vaccination_rates_adults        # required per source: name, source_url,
          source_url: https://raw.githubusercontent.com/.../KVIS_Impfquoten_Erwachsene.tsv
          lakefs_object_path: vaccination/routine/RKI__kvis_vaccination_rates_adults.tsv
          mariadb_table: kvis_vaccination_rates_adults    #   lakefs_object_path, mariadb_table
          display_name: ...                          # optional per source: display_name, description,
          description: ...                           #   source_delimiter, source_skiprows, source_low_memory,
                                                     #   qid_seed, component_name, derive
        - name: kvis_vaccination_rates_children
          ...
```

What a run does, per source one after the other (so only one DataFrame is in memory): download,
commit to `data-raw` with its own raw FDO, load into its own MariaDB table (replace mode), and write
the Parquet file to a temporary directory. After the last source the Parquet files and **one**
processed FDO are uploaded to `data-processed` and committed together. Notes:

- The QID of each raw FDO comes from the source file name (as for single-file datasets), or from the
  source's own `qid_seed` when that name is not unique (e.g. two files called `metadata.tsv.gz`); the
  QID of the combined processed FDO comes from `qid_seed`, which is therefore required. Likewise the
  Parquet file is named after the source file, or after the source's `component_name`. The processed FDO lists the
  raw FDOs in `prov:wasDerivedFrom` and takes the latest `source_changed_at` of the sources.
- There is no early exit when nothing changed: a run always downloads, reloads the MariaDB tables
  and rewrites the Parquet files, like `run_dataset` does. Use a `schedule` that matches how often
  the source changes. The sources are not processed atomically: if the second source fails, the first
  is already committed and loaded.
- Column types come from pandas, as for all datasets; MariaDB columns are `TEXT`.
- Files stored in Git LFS (see below) work with their normal `raw.githubusercontent.com` URL.
- `source_low_memory: false` makes pandas infer each column's type from the whole file. A file whose
  columns hold numbers in early rows and text later (WHO FluNet) needs it, or it cannot be written to
  Parquet.

### Derived table

A collection can also publish one table computed from its sources: `derived_table` (under
`parameters:`) names it, and each source that contributes has a `derive` mapping. So far the only
derivation is the circulating subtypes (`tasks/circulation.py`): each source is turned into weekly
counts per country and subtype by an adapter for its **format**, and the counts of all sources are
combined into shares. The derived table is the first component of the dataset and is also loaded into
MariaDB under its name, which must be the key or start with `<key>_`.

| `derive.format` | Source shape | Used for |
|---|---|---|
| `nextstrain_counts` | `location`, `clade`, `date`, `sequences` (counts per day) | SARS-CoV-2 |
| `nextstrain_metadata` | one row per sequence: `date`, `country`, a subtype column (`subtype_column`, default `clade`) | RSV-A, RSV-B |
| `flunet` | WHO FluNet, one column per subtype, one row per country, week and surveillance system | influenza |

Further options: `pathogen` (required except for `flunet`), `subtype_system` and `source` (defaults per
format), `subtype_fallback` (subtype of a sequence without one, e.g. `A` for the RSV-A file) and `host`
(`nextstrain_metadata` only, default `human`). Sources with the same `pathogen`, `subtype_system` and
`source` share one total, so their shares add up to 1 together (the RSV-A and RSV-B files); counts of
different sources are never added up. Another virus whose data come in one of these formats (e.g.
Nextstrain's mpox or dengue metadata) is added as one more source, without code; a new format needs
one adapter function in `tasks/circulation.py`.

The table has one row per ISO week, country, pathogen and subtype: `week_start` (Monday), `iso_year`,
`iso_week`, `country`, `country_code` (ISO 3166-1 alpha-3, empty where there is none), `pathogen`,
`subtype_system`, `subtype`, `count`, `total` and `share` (`count / total`), and `source`.

## Downloads and MariaDB writes

- `download_file` stores a gzip file decompressed (e.g. Nextstrain's `.tsv.gz`), so the raw object is
  the plain table its `lakefs_object_path` names.
- `download_file` detects a Git LFS pointer (`raw.githubusercontent.com` returns only that for LFS
  files), fetches the real file from `media.githubusercontent.com`, and verifies size and sha256
  against the pointer. A pointer is never kept; unresolvable pointers raise an error.
- `store_to_mariadb` inserts 50,000 rows per `executemany` call, so memory does not grow with the table
  (a table of up to 50,000 rows is one call, as before). Existing tables keep all columns as `TEXT`.

## Column descriptions

A processed data file lists its columns in `tableSchema` on its FDO component: name, type in the file,
the publisher's type where it differs (`sourceType`), description and allowed values. `table_schema` of a
dataset, or of one source of a collection, says where they come from:

| Value | Source |
|---|---|
| `rki` | `datapackage.json` of the RKI repository of `source_url` |
| `who` | WHO's FluMart metadata view `VIW_FLU_METADATA` |
| `file` | `schemas/<dataset key or component name>.json` in this repository |

A collection's derived table is described when `schemas/<derived_table>.json` exists. If the publisher
cannot be read, the previous record's columns are kept when the file's column names and types are
unchanged (they may be out of date); otherwise the record has none. This never stops a download.

## Configured datasets

All sources are public RKI GitHub repos, the WHO FluMart API, the Open-Meteo API or Nextstrain. Each dataset gets a deployment named `download__<key>`. All run nightly at 01:00 except where the schedule column says otherwise.

| Key | Source | lakeFS path | Schedule |
|---|---|---|---|
| `grippeweb` | RKI GrippeWeb | `incidence/influenza/RKI__grippeweb.tsv` | nightly |
| `influenza_cases_germany` | RKI Influenzafälle | `incidence/influenza/RKI__influenza_cases_germany.tsv` | nightly |
| `corona_incidence_germany` | RKI COVID-19 7-Tage-Inzidenz | `incidence/covid/RKI__covid_germany.csv` | nightly |
| `corona_incidence_states` | RKI COVID-19 7-Tage-Inzidenz Bundesländer | `incidence/covid/RKI__covid_states.csv` | nightly |
| `rsv_cases_germany` | RKI RSV-Fälle | `incidence/rsv/RKI__rsv_cases_germany.tsv` | nightly |
| `are_consultation_incidence` | RKI ARE-Konsultationsinzidenz | `incidence/respiratory/RKI__are_consultation_incidence.tsv` | nightly |
| `wastewater_surveillance_aggregate` | RKI AMELAG aggregiert | `wastewater/RKI__wastewater_surveillance_aggregate.tsv` | nightly |
| `wastewater_surveillance_stations` | RKI AMELAG Einzelstandorte | `wastewater/RKI__wastewater_surveillance_stations.tsv` | nightly |
| `notaufnahme_surveillance` | RKI Notaufnahmesurveillance | `surveillance/emergency_dept/RKI__notaufnahme_surveillance.tsv` | nightly |
| `sari_hospitalization_incidence` | RKI SARI-Hospitalisierungsinzidenz | `surveillance/hospital/RKI__sari_hospitalization_incidence.tsv` | nightly |
| `covid_hospitalizations` | RKI COVID-19-Hospitalisierungen | `surveillance/hospital/RKI__covid_hospitalizations.csv` | nightly |
| `weather_berlin_daily` | Open-Meteo Berlin (daily) | `climate/temperature/open-meteo__weather_berlin_daily.csv` | nightly |
| `weather_berlin_hourly` | Open-Meteo Berlin (hourly) | `climate/temperature/open-meteo__weather_berlin_hourly.csv` | nightly |
| `who_flunet_germany` | WHO FluNet (FluMart API) | `incidence/influenza/WHO__flunet_germany.csv` | nightly |
| `who_fluid_germany` | WHO fluID (FluMart API) | `surveillance/respiratory/WHO__fluid_germany.csv` | nightly |
| `kvis_vaccination_rates` (two files, one dataset) | RKI KV-Impfsurveillance | `vaccination/routine/RKI__kvis_vaccination_rates_adults.tsv` and `..._children.tsv` | weekly, Mon 03:00 |
| `circulating_subtypes` (four files and a derived table, one dataset) | Nextstrain (SARS-CoV-2 clade counts, RSV-A and RSV-B metadata), WHO FluNet (all countries) | `circulation/{covid,influenza,rsv}/...` | weekly, Mon 04:00 |
| `intensive_care_capacity` (two files, one dataset) | RKI Intensivkapazitäten (DIVI-Intensivregister) | `surveillance/hospital/RKI__intensive_care_capacity_germany.csv` and `..._states.csv` | nightly |
| `hospital_bed_occupancy` (two files, one dataset) | RKI Krankenhaus-Bettenbelegung | `surveillance/hospital/RKI__hospital_bed_occupancy_germany.csv` and `..._states.csv` | nightly |
| `emergency_dept_length_of_stay` | RKI / AKTIN Aufenthaltsdauer in Notaufnahmen | `surveillance/emergency_dept/RKI__emergency_dept_length_of_stay.csv` | nightly |
| `excess_mortality` | RKI Übersterblichkeitsbericht | `surveillance/mortality/RKI__excess_mortality.tsv` | nightly |
| `covid_are_consultation_incidence` | RKI COVID-ARE-Konsultationsinzidenz | `incidence/covid/RKI__covid_are_consultation_incidence.csv` | nightly |
| `covid_deaths` (three files, one dataset) | RKI COVID-19-Todesfälle | `surveillance/mortality/RKI__covid_deaths_germany.csv`, `..._states.csv`, `..._age_groups.csv` | nightly |

## CI

Pushing to `main` builds and pushes the image to GHCR, then runs the test suite inside the built image. The workflow can also be started by hand (`workflow_dispatch`: Actions tab, *Run workflow*).
