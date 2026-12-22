# maude-lakehouse
[![CI](https://github.com/cjburgoyne/maude-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/cjburgoyne/maude-lakehouse/actions/workflows/ci.yml)

A lakehouse for the FDA's MAUDE medical device adverse event data. Raw public files are landed unchanged and
parsed into a source-preserving bronze layer; typed silver tables and targeted gold models on Databricks are next.

**Status:** early, at zero recurring cost. M0 (spike) and M1 (bronze in Databricks, `v0.2.0`) are done; M2, a
first silver and gold slice, is next (see the [roadmap](#roadmap)).

Downloading with change detection, file landing (checksums, content-addressed storage, manifest), source
profiling, and the bronze parser are in place and have been run on 89 million records
([spike report](docs/spike-report.md)), and all of bronze is loaded into Databricks
([ADR 0006](docs/adr/0006-bronze-to-databricks.md)).

## What this demonstrates

- **Every record accounted for:** 89.2 million records from 42 FDA files parsed into bronze. Record and line
  counts reconcile for every file; 3 malformed records went to quarantine with their raw bytes, and none were
  dropped ([spike report](docs/spike-report.md)).
- **Profiling before parsing:** the files' quirks (records end at CRLF, encodings mixed line by line, device
  columns that change when FDA rebuilds a file) were measured first and informed the parser design
  ([ADR 0003](docs/adr/0003-bronze-layer.md)).
- **Change data capture from evidence:** the monthly Add and Change files were analyzed in bronze before the
  silver merge was designed ([analysis](analysis/cdc_questions.py), [ADR 0005](docs/adr/0005-silver-add-change.md)).
- **Engineering hygiene:** a pytest suite run in CI on Linux and Windows with branch coverage, type checking
  (ty), Dependabot, lint, format, and spell-check hooks, a protected `main` with pull requests, and an ADR for
  each design decision.

## Why

MAUDE (Manufacturer and User Facility Device Experience) is the FDA's public database of medical device adverse
event reports. It is a realistic data engineering problem:

- Pipe-delimited text files with embedded delimiters, line breaks, and encoding issues
- Historical files split differently by file family (cumulative files for some, one file per year for others)
- Monthly "Add" and "Change" files that both update existing reports and add new child records, so loading
  them correctly is a change data capture problem, not an append

## Constraints

**Zero recurring cost.** Everything runs on options that stay free: Databricks Free Edition, GitHub (code, CI, and
releases), and a laptop. That shapes the design, deliberately:

- Free Edition can't download from FDA, so downloading and bronze parsing run outside Databricks, and bronze is
  uploaded to a Unity Catalog volume ([ADR 0006](docs/adr/0006-bronze-to-databricks.md)).
- The manifest is SQLite in the project folder, not a hosted database
  ([ADR 0002](docs/adr/0002-manifest-location.md)).
- Runs are CLI commands, not a managed scheduler or cloud functions.

The questions this usually raises:

 - **Why not just download straight into Databricks?** Free Edition can't reach FDA's servers.
 - **Why not S3, DynamoDB, or Lambda?** They aren't free; every component here stays free.
 - **Why SQLite?** One writer and no service to run; Databricks gets its own manifest view
   ([ADR 0002](docs/adr/0002-manifest-location.md)).
 - **Why no orchestrator?** It's next: a `run` command on a GitHub Actions schedule (M3 in the
   [roadmap](#roadmap)).

Some things you might expect here aren't built yet but will be, within the constraint: silver, gold with dbt,
and an end-to-end `run` command on a schedule (see the [roadmap](#roadmap)). Others are left out because they
cost money. [ADR 0007](docs/adr/0007-zero-recurring-cost.md) describes each area in three stages: today, next
(still free), and at scale or with a budget.

## Data source

[FDA MAUDE data files](https://www.fda.gov/medical-devices/medical-device-reporting-mdr-how-report-medical-device-problems/mdr-data-files),
updated monthly. FDA data is in the public domain. No data is stored in this repository.

## Architecture

Built: download, raw, bronze, and the upload to a Databricks Unity Catalog volume. Planned: silver and gold.

```
FDA file server
      │  download if changed (HEAD check), validate, checksum      laptop or GitHub Actions
      ▼
raw         original zip files, unchanged, content-addressed (sha256), recorded in a manifest
      │  parse; quarantine rows that fail, never drop them silently
      ▼
bronze      source-preserving Parquet with file-level lineage
      │  upload to a Unity Catalog volume
      ▼
─────────────────────────────── Databricks Free Edition ───────────────────────────────
      │  merge monthly Add/Change files (CDC), type and deduplicate
      ▼
silver      typed, deduplicated Delta tables
      │  dbt models with tests
      ▼
gold        targeted dimensional models
```

## What's here now

- `src/maude_lakehouse/ingestion/download.py`: checks each FDA file with a `HEAD` request and downloads it only
  if the server reports a change since the last download; checks that the whole file arrived, then lands it
  ([ADR 0004](docs/adr/0004-download-change-detection.md)).
- `src/maude_lakehouse/families.py`: the FDA file-naming rules in one place: each file's dataset, role (history,
  annual, current, Add, Change, lookup), and year, plus named file sets such as `monthly`.
- `src/maude_lakehouse/ingestion/landing.py`: validates a source zip, stores it by SHA-256 so identical files
  are never duplicated, and copies atomically (temporary file, verify, rename).
- `src/maude_lakehouse/ingestion/manifest.py`: SQLite manifest (`metadata/ingestion.db`) with one row per
  unique file content, one row per landing, one row per download check, each parsed version's header and
  counts, and each upload. SQLite is the working record; each upload also writes the version's manifest entry to
  the volume, so Databricks rebuilds the manifest as a view ([ADR 0002](docs/adr/0002-manifest-location.md)).
- `src/maude_lakehouse/profiling/source_profile.py`: profiles source zips (encoding, line endings, records
  split across lines, field counts, column shapes, header changes); its results settled the bronze design in
  [ADR 0003](docs/adr/0003-bronze-layer.md).
- `src/maude_lakehouse/bronze/`: parses each landed version into `data.parquet` (every column a string, plus
  lineage) and `quarantine.parquet` (malformed records with their raw bytes), checks that every record and line
  is accounted for, and records headers and counts in the manifest ([ADR 0003](docs/adr/0003-bronze-layer.md)).
- `src/maude_lakehouse/bronze/upload.py`: uploads parsed versions to the volume (only `data.parquet` and
  `quarantine.parquet`), checks each file's size, then writes a one-line completion marker, `upload.json`, with
  the version's manifest entry. A re-upload removes the marker first, so a half-finished upload is never read as
  complete ([ADR 0006](docs/adr/0006-bronze-to-databricks.md)).
- `src/maude_lakehouse/cli.py`: the `maude-lakehouse` command, with `download`, `land`, `profile`, `parse`, and
  `upload` subcommands.
- `analysis/cdc_questions.py`: answers the change data capture questions by querying bronze with DuckDB; prints
  aggregates only.
- Databricks: all bronze for `mdrfoi`, `device`, and `foitext` (45 versions, including the December 2026 files)
  is in a Unity Catalog volume. A view over the upload markers lists every version, and its bronze and quarantine
  counts match the local manifest ([ADR 0006](docs/adr/0006-bronze-to-databricks.md)).
- `docs/`: the [spike report](docs/spike-report.md) and [ADRs](docs/adr/); release notes are in
  [`CHANGELOG.md`](CHANGELOG.md).

## Getting started

Requires [uv](https://docs.astral.sh/uv/) and Python 3.12.

```bash
uv sync
uv run pytest
```

### Try it on real data (under a minute)

`foitextthru1995.zip` is a small (3.6 MB) FDA narrative file that hasn't changed since 2016, so your results
should match these exactly:

```bash
uv run maude-lakehouse download foitextthru1995.zip
uv run maude-lakehouse parse --pending
uv run maude-lakehouse download foitextthru1995.zip --check-only
```

- `download` lands the zip under `data/raw/foitext/` with SHA-256 `8ed81da25b32c2e3...`.
- `parse` reports 27,401 lines read, 27,400 records, 27,400 bronze rows, and 0 quarantined: every line is
  accounted for (the extra line is the header).
- The second `download --check-only` reports `unchanged`, because the server's `Last-Modified`, size, and ETag
  match the first download, so nothing is fetched again.

Check whether FDA files have changed, download and land them, profile what was landed, and parse it into
bronze:

```bash
uv run maude-lakehouse download --set monthly --check-only
uv run maude-lakehouse download --set monthly
uv run maude-lakehouse profile data/raw/device/sha256-*.zip
uv run maude-lakehouse parse --pending
```

Downloads land in `data/raw/<dataset>/`, bronze output goes to `data/bronze/<dataset>/version_id=<id>/`, the
manifest is `metadata/ingestion.db`, and profile reports are written to `metadata/profiles/`. Git ignores all of
them. `parse` also takes version ids (to reparse, which replaces that version's output) and `--dataset`.
`--set monthly` is the nine files FDA republishes each month for `mdrfoi`, `device`, and `foitext` (current year,
Add, and Change); `download` also takes file names, alone or alongside a set.

### Upload bronze to Databricks

Needs a Databricks workspace (Free Edition works) with the catalog, schema, and volume from
[ADR 0006](docs/adr/0006-bronze-to-databricks.md), the Databricks CLI for signing in, and the optional SDK:

```bash
uv sync --extra databricks
databricks auth login --host <workspace-url> --profile maude
uv run maude-lakehouse upload --pending --dry-run
uv run maude-lakehouse upload --pending
```

`--pending` selects every parsed version not yet uploaded, or re-parsed since its last upload. Each goes to
`/Volumes/maude_lakehouse/bronze/files/<dataset>/version_id=<id>/`; `--profile` and `--volume` change the
defaults, and `upload` also takes version ids and `--dataset`. In Databricks, the markers become the manifest:

```sql
CREATE OR REPLACE VIEW maude_lakehouse.bronze.versions AS
SELECT * FROM read_files(
  '/Volumes/maude_lakehouse/bronze/files/*/*/upload.json',
  format => 'json',
  partitionColumns => ''
);
```

Design decisions are recorded in [`docs/adr/`](docs/adr/); conventions are in
[`CONTRIBUTING.md`](CONTRIBUTING.md).

## Non-goals

- Not a safety or regulatory analysis product. MAUDE cannot be used to establish incidence rates: reports have
  no denominator, are subject to reporting bias, and may be duplicated.
- No manufacturer comparisons or rankings. Any published analysis is at product-category level.

## Roadmap

Milestones are ordered; dates aren't fixed. Each is a coherent, testable slice, all within the zero-cost
constraint ([ADR 0007](docs/adr/0007-zero-recurring-cost.md)).

- **M0, spike (done, `v0.1.0`):** download and profile the core file families; document what's actually in the
  files ([spike report](docs/spike-report.md)).
- **M1, bronze in Databricks (done, `v0.2.0`):** bronze with quarantine and lineage for `mdrfoi`, `device`, and
  `foitext`, uploaded with the `upload` command and verified against the local manifest.
- **M2, a silver and gold slice:** type checking with ty, coverage reporting, and Dependabot (done); then one
  family end to end with idempotent monthly Add/Change merges ([ADR 0005](docs/adr/0005-silver-add-change.md),
  proposed), dbt tests, one gold mart, and a sample query.
- **M3, automation:** a `maude-lakehouse run` command and a scheduled GitHub Actions workflow with retries, run
  history, and a run summary; a status command; manifest migrations and backup; a SQL bootstrap and an Asset
  Bundle for the silver job.
- **M4, hardening:** a live smoke test, supply-chain checks, input hardening, data-quality checks, and the
  remaining families (patient and problem codes).
- **Later (ideas, not commitments):** openFDA enrichment, and an AI layer over the report narratives
  (retrieval and classification, measured against an evaluation set).

## License

[MIT](LICENSE)
