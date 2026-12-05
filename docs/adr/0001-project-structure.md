# ADR 0001: Project structure and entry point

- Status: Accepted
- Date: 2026-11-23

## Context

The first module (`ingestion/landing.py`) is a set of functions. More steps are coming (download, parse, upload
to Databricks), and they need to be run in order from a laptop, from GitHub Actions, and eventually from
Databricks jobs. The question is where that orchestration lives.

## Decision

1. All pipeline logic lives in the installable package under `src/maude_lakehouse/`.
2. Orchestration from the command line goes through one thin entry point, `maude_lakehouse/cli.py`, registered
   in `pyproject.toml` as `maude-lakehouse`. Each step is a subcommand (`land` now; `download`, `parse`,
   `upload` later) that parses arguments, calls library code, and prints the result.
3. Modules are split by responsibility, only when there's a reason to:

   ```
   src/maude_lakehouse/
     cli.py              thin command-line entry point
     ingestion/
       landing.py        land_file: validate, hash, store, record
       manifest.py       SQLite manifest (versions and observations)
     parsing/            bronze parsing (next)
   tests/
   notebooks/            exploration only, outputs stripped
   ```

   `integrity.py` (hashing and zip validation) and `config.py` (storage locations per environment) are split out
   when they're needed, not before.

## Alternatives considered

- **A `scripts/` folder of orchestration scripts.** Rejected: scripts outside the package import it through
  path workarounds, aren't installed with it, and are rarely tested. Fine for one-off admin tasks, not for the
  pipeline.
- **Notebooks as the pipeline.** Rejected: hard to test, review, and version. Notebooks stay for exploration.
- **A CLI framework (Typer, Click).** Not needed yet; `argparse` from the standard library is enough for a few
  subcommands and adds no dependency. Revisit if the CLI grows.
- **Classes or plugin interfaces for storage and steps.** Rejected for now: there is only one implementation of
  each. Add an abstraction when a second implementation exists.

## Consequences

- `uv run maude-lakehouse land <zip> --dataset device` works anywhere the package is installed.
- The same entry point can run as a Databricks job task from a built wheel (Python wheel task in Databricks
  Asset Bundles) without restructuring.
- Library functions stay testable without the CLI; the CLI gets its own small tests.

## Update 2026-11-26

The decision is unchanged. Two subcommands and their modules have been added since:

- `download` (`ingestion/download.py`): checks FDA files for changes and lands the ones that changed (ADR 0004).
  The manifest gained a third table, `source_file_checks`.
- `profile` (`profiling/source_profile.py`): profiles source zips to answer the open questions in ADR 0003.

## Update 2026-11-29

The decision is unchanged. Since the last update:

- `parse` (`bronze/reader.py`, `bronze/writer.py`, `bronze/parse.py`): parses landed versions into bronze Parquet
  (ADR 0003). The bronze code lives in `bronze/`, not the `parsing/` folder shown in the tree above. The manifest
  now has five tables; `source_file_headers` and `bronze_parses` were added.
- `analysis/`: scripts that query bronze to answer design questions, such as `cdc_questions.py` (ADR 0005). They
  aren't part of the pipeline or the package, which is the case the `scripts/` alternative above allows for.

## Update (2026-12-04)

`config.py` now exists, as decision 3 anticipated: it defines where the manifest, downloads, raw zips, and bronze
output live relative to the project root, so modules no longer build those paths themselves. Bronze parsing lives
in `bronze/` rather than the `parsing/` folder sketched above.
