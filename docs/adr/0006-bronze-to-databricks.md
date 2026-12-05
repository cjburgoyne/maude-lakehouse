# ADR 0006: Getting bronze into Databricks

- Status: Accepted
- Date: 2026-12-02 (accepted 2026-12-03, after the full backfill)

## Context

Bronze is built outside Databricks, on a laptop or in GitHub Actions (ADR 0003), because Databricks Free Edition
limits outbound internet access and can't download from FDA. Silver runs on Free Edition (ADR 0005). ADR 0002 left
open how files reach a Unity Catalog volume. This ADR settles that, based on a spike run on 2026-12-02.

**The spike.** A catalog `maude_lakehouse` with a schema `bronze` and a volume `files`. One small version
(`foitextthru1995`, version 30) was uploaded through the workspace UI in a few seconds, read with `read_files`, and
written to a Delta table:

- 27,400 rows, matching the local parse.
- Lineage survived: `_source_version_id` = 30 and `_parser_version` = `1` on every row; `quarantine.parquet` had 0
  rows.
- `read_files` added two columns of its own: `version_id`, inferred from the `version_id=30` folder name, and
  `_rescued_data`, for values that don't fit the inferred schema. Both checks came back clean: no rescued rows, and
  `version_id` always equal to `_source_version_id`.

**Size.** The full bronze output for 89.2 million records is about 4.3 GB of Parquet: `device` 1.0 GB, `foitext`
2.4 GB, `mdrfoi` 0.9 GB.

## Decision

1. **Unity Catalog layout.** One catalog, `maude_lakehouse`, with a schema per layer: `bronze`, `silver`, and later
   `gold`. If the original zips are archived in Databricks, they go in their own schema (`raw`), not in `bronze`.
2. **The volume mirrors the local bronze layout exactly:**

   ```
   local:   data/bronze/<dataset>/version_id=<id>/data.parquet
   volume:  /Volumes/maude_lakehouse/bronze/files/<dataset>/version_id=<id>/data.parquet
   ```

   The same relative path in both places makes the upload a straight copy and lineage easy to trace. Version ids
   are unique across datasets, so the dataset folder isn't needed to avoid collisions; it's there so a whole family
   can be read with one path pattern (`files/<dataset>/*/data.parquet`). A plain folder name doesn't create a column.
3. **Upload in three steps.** The workspace UI for the spike; the Databricks CLI for the backfill; then an `upload`
   subcommand (using the Databricks SDK) that records each uploaded version in the manifest, so silver knows which
   versions are available. Re-uploading a version replaces its files. Only the files bronze produces
   (`data.parquet` and `quarantine.parquet`) are copied, so stray files such as macOS `.DS_Store` never reach the
   volume.
4. **Read files, not folders.** Each version folder holds `data.parquet` and `quarantine.parquet`, which have
   different schemas, so reads name the file. Loads drop the inferred `version_id` column (it duplicates
   `_source_version_id`). A non-null `_rescued_data` value fails the load: it means a file didn't match the expected
   schema, the same kind of signal as bronze's count reconciliation. Families with more than one header version
   (`device` has three) are read with `mergeSchema => true`, so columns missing from a file come back as null rather
   than as rescued data.
5. **Silver selects explicit columns.** No `SELECT *` from bronze, so added columns (like the two above) can't leak
   into silver tables.
6. **No full Delta copy of bronze.** Silver reads bronze files from the volume during each batch. A Delta copy
   would roughly double storage (to about 8-9 GB) and add nothing silver needs. The spike's Delta table is
   disposable.
7. **Credentials stay out of the repo.** The CLI and SDK authenticate with OAuth (user-to-machine) through a profile
   created with `databricks auth login`. Profiles live in a single hidden file in the home folder,
   `~/.databrickscfg` (not a folder, unlike AWS's `~/.aws/`); the profile holds the workspace address but no token,
   and the CLI manages the short-lived tokens itself. If a token is ever needed, it goes in `.env`, which git
   ignores. No tokens in code, config, or notebooks.

## Alternatives considered

- **Renaming folders to avoid the inferred `version_id` column** (for example `v30`). Rejected: the volume would no
  longer mirror the local layout, and dropping one column is simpler.
- **A Delta table per bronze version.** Rejected for now: doubles storage for no benefit to silver (decision 6).
- **Auto Loader or Lakeflow Declarative Pipelines to pick up new files.** Deferred: monthly uploads are small and
  infrequent, and Free Edition limits pipelines. Revisit if uploads become frequent.
- **Uploading through the UI permanently.** Rejected: manual, not repeatable, and nothing records what was
  uploaded.

## Consequences

- The full backfill took about 35 minutes at about 3 MB/s, limited by upload bandwidth rather than the CLI; monthly
  Add and Change uploads are a fraction of that.
- The manifest becomes the record of what has been uploaded, in addition to what has been landed and parsed.
- ADR 0002's open item on how files reach the volume is answered here.

## Backfill results (2026-12-02 to 2026-12-03)

All bronze output was uploaded and read back with `read_files`; every count matches the local parse.

| Family | Versions | Size | Upload | Bronze rows | Quarantine | Rescued |
|---|---|---|---|---|---|---|
| `mdrfoi` | 4 | 0.9 GB | UI, about 5 min | 31,102,460 | 3 | 0 |
| `device` | 32 | 1.0 GB | CLI, under 15 min | 31,149,921 | 0 | 0 |
| `foitext` | 6 | 2.4 GB | CLI, 13 min | 26,939,322 | 0 | 0 |

- `databricks fs cp -r <local version folder> dbfs:/Volumes/.../files/<dataset>/version_id=<id>` copies the folder's
  contents without adding a nesting level, and skips files that already exist, so an interrupted copy can be rerun.
- Counting a family across all its versions took about 12 seconds on Free Edition serverless compute. That is a
  floor, not an estimate for a silver batch.
- The spike's folder and Delta table were removed afterwards.

## Open questions

- **Free Edition storage quota for volumes:** 4.3 GB uploaded without errors, but the limit is still unknown. Silver
  tables will need room too.
- **The `upload` command's manifest record:** a new table, or a column on `source_file_versions`. Decide when
  building it.
- **Archiving raw zips in Databricks:** worth doing for replay, or is the local raw store enough?

## Update (2026-12-03): the `upload` command

Step 3 of decision 3 is built, and the second open question is answered:

- **Manifest record: a new table, `bronze_uploads`,** with one row per upload tied to the `parse_id` it uploaded.
  A version re-parsed after its upload counts as pending again; a column on `source_file_versions` couldn't keep
  that history.
- **A completion marker.** After both Parquet files are copied and their sizes match the local ones, the upload
  writes `_upload.json` to the version folder: the version's manifest entry (source file, SHA-256, parse counts,
  parser version, header, file sizes) as one line of JSON. A re-upload deletes the marker first. Silver reads only
  versions that have a marker, so a half-finished upload is never read as complete. The marker is the one file
  besides the two Parquet files that reaches the volume.
- **The markers are the manifest in Databricks** (ADR 0002): `maude_lakehouse.bronze.versions` is a view over
  `read_files('.../files/*/*/_upload.json', format => 'json', partitionColumns => '')`. `partitionColumns => ''`
  stops `read_files` from adding its own `version_id` column from the folder name.
- **The SDK is an optional extra** (`uv sync --extra databricks`), so the core install stays small and CI tests the
  command with a stand-in client.
- The 42 versions uploaded with the CLI have no marker; they are uploaded again once with the command (about 35
  minutes), so every version in the volume has one.

## Correction (2026-12-05): the marker's name

The first real run of `upload` showed that `read_files` can't see `_upload.json`: Databricks file readers skip
file names that start with `_` or `.` (the convention behind Spark's `_SUCCESS` files), even when the path names
the file exactly, so the `bronze.versions` view failed with `CF_FAILED_TO_INFER_SCHEMA`. A copy of one marker
without the underscore read correctly. The marker is now `upload.json`, and the view reads
`.../files/*/*/upload.json`. The 45 markers written before the rename were copied to the new name in place, and the
old ones deleted, without re-uploading the Parquet files.
