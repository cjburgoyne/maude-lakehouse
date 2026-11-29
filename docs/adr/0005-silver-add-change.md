# ADR 0005: Silver layer: applying FDA snapshot, Add, and Change files

- Status: Proposed
- Date: 2026-11-28

## Context

Bronze holds every landed FDA file as Parquet, one set per source version (ADR 0003). Silver, on Databricks Free
Edition, turns those versions into Delta tables that hold the current state of each report. FDA publishes three
kinds of file for each family (`mdrfoi` reports, `device` rows, `foitext` narratives):

- **Snapshots:** a cumulative history file (`mdrfoithru2025`, rebuilt yearly; the current one is from June 2026),
  annual files (`device2024`, `foitext2024`, ...), and a current-year file (`mdrfoi.zip`, `device.zip`,
  `foitext.zip`) rebuilt every month.
- **Add:** reports added during the month.
- **Change:** reports changed during the month, from any year.

The CDC questions in the M0 spike were answered by querying bronze (`analysis/cdc_questions.py`, run on
2026-11-28 against the files published in November 2026). The findings this decision rests on:

| Finding | Evidence |
|---|---|
| Add and Change cover one month | Add `DATE_ADDED` all in 2026-10; Change `DATE_CHANGED` 2026-10-01 to 2026-10-31 (31 dates) |
| Change spans all years | 3,110,421 Change keys are in the history file, 850,540 in the current-year file |
| A Change row is the whole record | Change vs current-year file: 848,488 of 850,540 rows identical in all 85 columns; device Change vs current identical in all 32 compared columns |
| Add rows are new reports | every Add key (291,947) is also in the current-year file and in no history file |
| Snapshots don't overlap | `mdrfoi` history and current-year files share no keys; each `mdrfoi` file has one row per report key |
| The current-year file already includes the month's Add and Change | see the two rows above; its `DATE_CHANGED` runs past the Change file's |
| Device rows have no stable id | `DEVICE_SEQUENCE_NO` never matches between files (0 of 850,540 single-row reports) |
| Device Change repeats rows | 5,131 reports have more than one row in device Change (up to 36); 3,352 rows are exact copies of another row for the same report, apart from `DEVICE_SEQUENCE_NO` |
| Text rows have a stable id | `MDR_TEXT_KEY` matches across files; Change vs current-year file: 911,120 shared texts, all identical |
| Differences from the June history file are mostly reformatting | in Change vs history, the most frequent differences are contact phone columns that FDA now leaves empty (1,369,693 rows each) and reporter code columns |

## Decision

1. **Silver holds the latest state only.** Three Delta tables: `reports` (one row per `MDR_REPORT_KEY`),
   `devices` (any number of rows per report), and `texts` (one row per `MDR_TEXT_KEY`). Every row keeps the bronze
   lineage columns of the record it came from. Change history (SCD Type 2) belongs to gold, built with dbt
   snapshots; earlier states can always be rebuilt from bronze versions.
2. **Source versions are applied as batches, in landing order.** The first batch is the backfill: every history,
   annual, and current-year snapshot. Each month after that, one batch holds that month's Add and Change files,
   applied in that order (Change wins when a report is in both: 288,316 were in November's). Within a batch, a
   later source version replaces an earlier one for the same key.
3. **Reports are replaced whole.** For each `MDR_REPORT_KEY` in a batch, the row is inserted if new and otherwise
   replaced in full, using `MERGE`. Fields are never patched individually. A report key that appears twice within
   one source version fails the batch (none do today).
4. **A report's devices are replaced as a set.** For each report key in a batch's device files, all existing
   device rows for that report are deleted and the batch's rows inserted, in one transaction. There is no key to
   merge device rows on. Exact duplicate rows (all columns equal except `DEVICE_SEQUENCE_NO`) are collapsed into
   one, with a `duplicate_count` column; the number collapsed is reported per batch.
5. **Texts are merged by `MDR_TEXT_KEY`.** Insert new, replace existing. Texts missing from a batch are kept: it
   isn't known yet whether a Change file sends all of a report's texts or only the changed ones (see "Open
   questions").
6. **Child rows are never dropped for lacking a report.** Device and text rows whose `MDR_REPORT_KEY` isn't in
   `reports` stay in silver, flagged as `has_report = false`, and are counted per batch. Today there are about 45
   device and about 5,700 text report keys like this, including the 3 reports quarantined in bronze.
7. **Silver doesn't delete reports.** No deletion signal has been observed. Once two monthly current-year
   snapshots exist, reports present in one and missing from the next are reported, not removed.
8. **Batches are idempotent and recorded.** A control table lists each applied batch: its source version ids,
   rows inserted, replaced, and collapsed, and orphan counts. Re-applying a batch gives the same tables, since
   every write replaces whole rows or whole sets.
9. **The current-year snapshot checks each monthly batch.** After a batch, silver's reports for the current year
   are compared with that month's current-year file: same keys, and rows equal apart from known differences.
   A mismatch above a threshold fails the run.

Typing rules (date formats per source, placeholders such as `*`, trimming) are left to a separate ADR; this one
only decides how versions combine.

## Alternatives considered

- **Rebuild from snapshots every month, ignoring Add and Change.** Rejected: the history file is rebuilt only once
  a year, so changes to earlier years (3.1 million reports in November's Change file) would be missing for up to
  a year.
- **Current-year snapshot for this year, Change only for earlier years.** Gives the same result (decision 9 shows
  the two agree), but needs two code paths. Kept as the check instead.
- **Merging device rows on `DEVICE_SEQUENCE_NO`.** Rejected: it is a row counter in each file, not a device id.
- **Patching only the fields that changed.** Rejected: Change rows are complete, so there is nothing to patch.
- **Keeping full history (SCD Type 2) in silver.** Rejected: gold needs it only for some columns, and much of
  what differs between versions is FDA reformatting (decision 1).
- **Treating a report missing from a newer snapshot as deleted.** Deferred until there is evidence of how FDA
  withdraws reports (decision 7).

## Consequences

- A monthly batch touches about 4 million reports, mostly from the Change file; silver merges on
  `MDR_REPORT_KEY`, so the Delta tables should be clustered on it.
- Silver follows FDA's latest export conventions. For example, contact phone columns that the history file still
  has become empty once a report comes through a Change file. The older values remain in bronze.
- Backfill order matters only where snapshots overlap, which is rare (1 device report key is in two annual files).
- Collapsed duplicates and orphans become data quality metrics, next to bronze's quarantine counts.

## Open questions

- **Does a Change file send all of a report's texts and devices, or only the changed ones?** For the 5,131
  multi-row device reports, compare their rows with the annual files; for texts, compare each report's text keys
  in Change with the snapshots. If Change sends only changed texts, decision 5 stands; if it sends all devices,
  decision 4 is confirmed.
- **19 `mdrfoi` and 195 `device` Change keys appear in no other file.** Possibly reports withdrawn from the
  snapshots; look at them before deciding how silver treats them.
- **2,052 Change rows differ from the current-year file in `REMEDIAL_ACTION` only.** Likely the order of
  comma-separated codes; if so, silver should sort them.
- **The December files** will confirm that Add and Change cover one month, and show whether reports ever
  disappear from a current-year snapshot.
- **Device files for 1998 and 1999** aren't assigned by `DATE_RECEIVED` (96 to 97% match); this affects only the
  backfill order.
