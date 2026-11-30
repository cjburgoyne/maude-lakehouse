# Changelog

All notable changes, by release. Versions follow the milestones in the README roadmap.

## 0.1.0 - 2026-11-29

The M0 spike: download, landing, profiling, and bronze for the `mdrfoi`, `device`, and `foitext` file families.
Findings are in [docs/spike-report.md](docs/spike-report.md).

### Added

- `download`: checks FDA files with `HEAD` requests and downloads only changed ones (ADR 0004).
- `land`: validates each zip, stores it by SHA-256, and records it in a SQLite manifest (ADF 0002).
- `profile`: reports encoding, line endings, split records, field counts, column shapes, and header changes.
- `parse`: writes bronze Parquet with lineage and a quarantine file, and checks that every record and line is
  accounted for (ADR 0003).
- `analysis/cdc_questions.py`: answers the change data capture questions by querying bronze.
- ADRs 0001 to 0005, the spike report, CI (lint, format, tests), and pre-commit hooks.

### Fixed

- A failed swap of bronze output now restores the earlier output.
- An unexpected error fails only that version, and `parse --pending` retries failed versions.
- `land` and `profile` print a one-line error instead of a traceback.
