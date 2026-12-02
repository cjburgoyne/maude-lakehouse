# ADR 0006: Getting bronze into Databricks

- Status: Proposed
- Date: 2026-12-02

## Context

Bronze is built outside Databricks, on a laptop or in Github Actions (ADR 0003), because Databricks Free Edition
limits outbound internet access and can't download from FDA. Silver runs on Free Edition (ADR 0005). ADR 0002 left
open how files reach a Unity Catalog volume. This ADR settles that, based on a spike run on 2026-12-02.

**The spike.** A catalog `maude_lakehouse` with a schema `bronze` and a volume `files`. One small version
(`foitextthru1995`, version 30) was uploaded through the workspace UI in a few seconds, read with `read_files`, and
written to a Delta table.

- 27,400 rows, matching the local parse
- Lineage survived: `_source_version_id` = 30 and `_parser_version` = `1` on every row; `quarantine.parquet` had 0
  rows.
- `read_files` added two columns of its own: `version_id`, inferred from the `version_id=30` folder name, and
  `_rescued_data`, for values that don't fit the inferred schema. Both checks came back clean: no rescued rows, and
  `version_id` always equal to `_source_version_id`.

**Size.** The full bronze output for 89.2 million records is about 4.3 GB of Parquet: `device` 1.0 GB, `foitext`
2.4 GB, `mdrfoi` 0.9 GB.

## Decision

1. **Unity Catalog layaout.** One catalog, `maude_lakehouse`, with a schema per layer: `bronze`, `sivler`, and later
   `gold`. If the original zips are archived in Databricks, they go in their own schema (`raw), not in `bronze`.
2. **The volume mirrors the local bronze layout exactly.**

   ```
   local: data/bronze/<dataset>/version_id=<id>/data.parquet
   volume: /Volumes/maude_lakehouse/bronze/files/<dataset>/version_id=<id>/data.parquet
   ```

   The same relative path in both places makes the upload a straight copy and lineage easy to trace. Version ids
   are unique across datasets, so the dataset folder isn't needed to avoid collisions; it's there so a whole family
   can be read with one path pattern (`files/<dataset>/*/data.parquet`). A plain folder name doesn't create a column.
3. **Upload in three steps:** The workspace UI for the spike; the Databricks CLI for the backfill; then an `upload`
   subcommand (using the Databricks SDK) that records each uploaded version in the manifest, so silver knows which
   versions are available. Re-uploading a version replaces its files.
4. **Read files, not folders.** Each version folder holds `data.parquet` and `quarantine.parquet`, which have
   different schemas, so reads name the file. Loads drop the inferred `version_id` column (it duplicates
   `_source_version_id`). A non-null `_rescued_data` value fails the load: it means a file didn't match the expected
   schema, the same kind of signal as bronze's count reconciliation.
5. **Silver selects explicit columns.** No `SELECT *` from bronze, so added columns (like the two above) can't leak
   into the silver tables.
6. **No full Delta copy of bronze.** Silver reads bronze files from the volume during each batch. A Delta copy
   would roughly double storage (to about 8-9 GB) and add nothing silver needs. The spike's Delta table is
   disposable.
7. **Credentials stay out of the repo.** The CLI and SDK authenticate with a profile in `~/.databrickscfg` or
   variables in `.env`, which git ignores. No tokens in code, config, or notebooks.

## Alternatives considered

- **Renaming folders to avoid the inferred `version_id` column** (for example `v30`). Rejected: the volume would no
  longer mirror the local layout, and dropping one column is simpler.
- **A Delta table per bronze version.** Rejected for now: doubles storage for no benefit to silver (decision 6).
- **Auto Loader or Lakeflow Declarative Pipelines to pick up new files.** Deferred: monthly uploads are small and
  infrequent, and Free Edition limits pipelines. Revisit if uploads become frequent.
- **Uploading through the UI permanently.** Rejected: manual, not repeatable, and nothing records what was
  uploaded.

## Consequences

- At typical home upload speeds, the 4.3 GB backfill takes from about 15 minutes to an hour; monthly Add and Change
  uploads are a fraction of that.
- The manifest becomes the record of what has been uploaded, in addition to what has been landed and parsed.
- ADR 0002's open item on how files reach the volume is answered here.

## Open Questions

- **Free Edition storage quota for volumes:** not yet known. Upload one family first (`mdrfoi`, 0.9 GB) and check
  before uploading the rest. Silver tables will need room too.
- **CLI authentication on Free Edition:** which method works (personal access token or OAth), to confirm during
  the backfill.
- **The `upload` command's manifest record:**: a new table, or a column on `source_file_versions`. Decide when
  buildin it.
- **Archiving raw zips in Databricks:** worth doing for replay, or is the local raw storage enough?
