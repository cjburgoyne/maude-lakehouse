# ADR 0002: Where the landing manifest lives

- Status: Proposed
- Date: 2026-11-23 (context updated 2026-11-26 and 2026-11-29; accepted 2026-12-03)

## Context

The landing step records every source file in a manifest: one row per unique content
(`source_file_versions`) and one row per time a file is seen (`source_file_observations`). The downloader adds
a third table, `source_file_checks`, with one row per check of an FDA URL (ADR 0004). The bronze parser adds
`source_file_headers` and `bronze_parses` and sets `processing_status` (ADR 0003); it runs where landing runs, so
the SQLite file still has a single writer. Today, the manifest is a SQLite file in `metadata/ingestion.db`, next
to the raw files.

Processing into silver and gold will run on Databricks Free Edition. Free Edition restricts outbound internet
access to a limited set of trusted domains, so downloading from the FDA has to happen outside the workspace (a
laptop or GitHub Actions). Raw files then get uploaded to a Unity Catalog volume. Landing and processing
therefore run in different places, and both need the manifest: landing writes it, processing reads it and
updates `processing_status`.

## Options

1. **SQLite stored alongside the raw files**, uploaded with them and read by Databricks.
   - Simple, already built, no extra services.
   - Two writers (landing outside, status updates inside Databricks) can conflict; SQLite on object storage
     isn't safe for concurrent writes.
2. **Delta table in Unity Catalog** as the manifest; the landing CLI writes to it through the Databricks SDK or
   SQL statement API after uploading.
   - One source of truth where processing happens; queryable with the rest of the lakehouse; time travel on
     the manifest itself.
   - Landing depends on Databricks being reachable; local development needs a stand-in.
3. **Split:** SQLite stays the landing system's record; Databricks keeps its own processing-status table,
   loaded from the uploaded files (or a manifest export) on each run.
   - Each side owns its own writes, so no shared-writer problem.
   - Two records to reconcile; needs a check that every landed version was processed.

## Decision

Option 3, with the Databricks side built from the uploads themselves:

1. **SQLite stays the working manifest** for every step that runs outside Databricks: download, land, profile
   parse, and upload. Those steps never need a connection to Databricks, except `upload` itself.
2. **Each upload publishes the version's manifest entry** to the volume as a one-line `_upload.json` marker
   (ADR 0006, update of 2026-12-03). A view over the markers, `maude_lakehouse.bronze.versions`, is the manifest
   in Databricks: which versions exist, where they came from, and their parse counts
3. **Silver keeps its own processing record,** the batch control table in ADR 0005. Silver writes it; nothing
   outside Databricks does. Comparing `bronze.versions` with the batch control table shows any uploaded version
   that hasn't been processed.

Each table still has a single writer, and data moves one way, from the laptop to Databricks.ork limits.

## Alternatives considered

- **Option 1 (one SQLite file, two writers):** rjected; SQLite on object storage isn't safe for concurrent writes.
- **Option 2 (a Delta table as the only manifest):** deferred. Every download check and parse would need a live
  SQL connection, local runs and tests would need a stand-in, and GitHub Actions would need Databricks
  credentials. Revisit when the pipeline runs on GitHub Actions: runners keep no disk between runs, so the SQLite
  file would need a home. The simplest one is the volume itself (download it at the start of a run, upload it at
  the end).

## Consequences

- How files reach the volume is settled by ADR 0006 (the `upload` command, using the SDK).
- Free Edition quotas for SQL and jobs are still to be confirmed during the silver work.
- The SQLite file isn't archived with uploads yet; that decision comes with running on GitHub Actions.
