# Changelog

All notable changes, by release. Versions follow the milestones in the README roadmap.

## Unreleased

### Added

- `families.py`: one classifier for FDA file names (dataset, role, year), used by `download` and the CDC analysis,
  and ready for silver (ADR 0005).
- `download --set monthly`: the current-year, Add, and Change files for the three core families, without typing
  them out.

### Changed

- Inferring a file's dataset now requires a known FDA file name rather than a matching prefix; for anything new,
  pass `--dataset`.

### Development

- Type checking with ty as a prek hook; coverage (with branches) reported in CI; Dependabot for uv, GitHub Actions,
  and pre-commit hooks. The Linux CI job installs the databricks extra, so the SDK adapter test runs there.
- DuckDB is now in the dev dependency group for `analysis/cdc_questions.py`.

### Documentation

- README: the roadmap marks M2's quality gates done, adds data-quality checks to M4 and a "Later" line, and
  "What this demonstrates" lists the new gates.
- ADR 0007 and a README "Constraints" section: the zero-recurring-cost constraint, and each part of the design
  in three stages (today, next while still free, and at scale or with a budget).

## 0.2.0 - 2026-12-05

M1: bronze in Databricks. The `upload` command copies parsed bronze to a Unity Catalog volume and
publishes each version's manifest entry there, so a view in Databricks lists what's available. All 45 versions of
`mdrfoi`, `device`, and `foitext` are uploaded, and the view's bronze and quarantine counts match the local manifest.

### Added

- `upload`: copies parsed bronze versions to a Databricks Unity Catalog volume with the Databricks SDK (optional
  extra: `uv sync --extra databricks`), checks each file's size, writes an `upload.json` completion marker with the
  version's manifest entry, and records each upload in a new `bronze_uploads` manifest table (ADR 0006).
- ADR 0002 accepted: SQLite stays the working manifest; the markers rebuild it in Databricks as a view.

### Changed

- Storage paths (manifest, downloads, raw, bronze) are defined once, in `config.py` (ADR 0001).

### Fixed

- The upload marker is `upload.json`, not `_upload.json`: Databricks file readers skip names starting with
  `_`, so `read_files` couldn't see the markers (ADR 0006 correction).

## 0.1.0 - 2026-11-29

The M0 spike: download, landing, profiling, and bronze for the `mdrfoi`, `device`, and `foitext` file families.
Findings are in [docs/spike-report.md](docs/spike-report.md).

### Added

- `download`: checks FDA files with `HEAD` requests and downloads only changed ones (ADR 0004).
- `land`: validates each zip, stores it by SHA-256, and records it in a SQLite manifest (ADR 0002).
- `profile`: reports encoding, line endings, split records, field counts, column shapes, and header changes.
- `parse`: writes bronze Parquet with lineage and a quarantine file, and checks that every record and line is
  accounted for (ADR 0003).
- `analysis/cdc_questions.py`: answers the change data capture questions by querying bronze.
- ADRs 0001 to 0005, the spike report, CI (lint, format, tests), and pre-commit hooks.

### Fixed

- A failed swap of bronze output now restores the earlier output.
- An unexpected error fails only that version, and `parse --pending` retries failed versions.
- `land` and `profile` print a one-line error instead of a traceback.
