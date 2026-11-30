# M0 spike report: what's in FDA's MAUDE files

- Date: 2026-11-28
- Data: FDA MAUDE files as published on 2026-11-26 (Add and Change files for October 2026)
- Scope: the three core file families: `mdrfoi` (reports), `device` (devices per report), and `foitext`
  (narratives). Patient and problem-code files are deferred to M2, where silver first needs them.

The spike had two goals: find out what the files actually contain before designing the pipeline, and build
enough of it (download, landing, profiling, bronze) to prove the design on all the data. Decisions live in the
ADRs; this report collects the evidence in one place.

## Summary

- **Records end at CRLF.** Line breaks inside text fields are a bare LF, so records split across lines can be
  rejoined exactly. A field-count heuristic agreed with this rule on every file, but isn't needed.
- **Encoding changes from line to line.** Most lines are ASCII; the rest are cp1252 or UTF-8, mixed in the same
  file. Every line decodes strictly as one or the other.
- **Device headers follow when FDA last rebuilt a file, not the year of its data.** Three versions (45, 31, and
  34 columns). 2001 and 2013 onward have the newest, because FDA regenerated them in December 2025.
- **Malformed records are rare:** 3 records with one extra delimiter, out of 89.2 million.
- **Bronze works on all of it:** 42 files, 89,191,706 records, every record and line accounted for, 3 quarantined
  and none dropped. The largest file (6.8 GB uncompressed) takes about 5 minutes on a laptop.
- **Monthly Add and Change files cover one month, and Change rows are whole records.** That decides how silver
  merges them (ADR 0005).

## Files covered

| Family | Files | Records |
|---|---|---|
| `mdrfoi` | history (`mdrfoithru2025`), current year, Add, Change | 31,102,463 |
| `device` | `foidevthru1997`, every year 1998 to 2025, current year, Add, Change | 31,149,921 |
| `foitext` | `foitextthru1995`, 2024, 2025, current year, Add, Change | 26,939,322 |

Not yet covered: `foitext` 1996 to 2023, patient files, and problem-code files.

## Method

Everything runs from the `maude-lakehouse` command (ADR 0001) on a laptop:

1. `download` checks each FDA file with a `HEAD` request and downloads only changed files (ADR 0004).
2. `land` stores each zip unchanged, by SHA-256, and records it in the manifest.
3. `profile` reads each zip line by line as bytes and reports encoding, line endings, split records, field
   counts, value shapes per column, and header differences. Reports are not committed; reports made with
   `--samples` contain raw values and never leave the machine.
4. `parse` writes bronze Parquet and checks that every record and line is accounted for (ADR 0003).
5. `analysis/cdc_questions.py` queries bronze with DuckDB to answer the change data capture questions. It
   prints counts and date ranges only.

## Findings

### Format

- Every record ends with CRLF. Bare LF lines occur only in `device` and `mdrfoi`, and in every file their number
  equals the extra lines of multi-line records (3,341 in `mdrfoithru2025`: 3,333 two-line and 4 three-line
  records). `foitext` has none. No file has a bare CR.
- Fields are separated by `|` with no quoting. Double quotes are ordinary text (about 319,000 lines in
  `foitext2024` contain one).
- Malformed records: 3, all in `mdrfoithru2025`, each with 87 fields instead of 86. Where the extra field is
  visible, it is in the manufacturer contact address, starting at a different column each time, so they can't be
  repaired by rule. None of the three reports appears, well formed, in any other `mdrfoi` file.
- Single narrative values reach about 10 million characters.

### Encoding

- No line failed both UTF-8 and cp1252. In the larger files, a few hundred to a few thousand non-ASCII lines are
  valid UTF-8 and the rest are cp1252.
- Byte `0xBF` (`¿`) is the most common non-ASCII byte in narratives (1.1 to 1.5 million per large file). It
  appears to stand for characters lost before FDA published the files. Bronze keeps it.

### Headers

`mdrfoi` (86 columns) and `foitext` (6 columns) have one header across all profiled files. `device` has three:

| Device files | Columns | Last modified on the FDA site | Date format |
|---|---|---|---|
| `foidevthru1997`, `foidev1998`, `foidev1999` | 45 | 2013 to 2015 | `MM/DD/YYYY` |
| `device2000`, `device2002` to `device2012` | 31 | October to November 2022 | `YYYY/MM/DD` |
| `device2001`, `device2013` to `device2025`, current year, Add, Change | 34 | December 2025 or later | `YYYY/MM/DD` |

Any of the 31-column files could gain three columns the next time FDA rebuilds it, at the same URL. Bronze maps
columns by name and flags a new header rather than failing on it.

`DEVICE_SEQUENCE_NO` is a row counter in the 34-column files (in the current-year file it runs from 1 to the row
count) and never matches between files, so nothing identifies a device within a report.

### Content notes for silver

- `mdrfoi` dates are `MM/DD/YYYY`, except `DATE_FACILITY_AWARE` (`YYYY/MM/DD HH:MM:SS.fff`). `SUPPL_DATES_*`
  columns hold `;`-separated lists.
- `*` is a placeholder in many code and flag columns. Some values have leading or trailing spaces.
- Some dates are implausible (the earliest `DATE_RECEIVED` is in 1900).
- About 25 `mdrfoi` columns, and `foitext.DATE_REPORT`, are empty in current files.

## Bronze run

| Family | Versions | Records | Bronze rows | Quarantined |
|---|---|---|---|---|
| `foitext` | 6 | 26,939,322 | 26,939,322 | 0 |
| `device` | 32 | 31,149,921 | 31,149,921 | 0 |
| `mdrfoi` | 4 | 31,102,463 | 31,102,460 | 3 |
| Total | 42 | 89,191,706 | 89,191,703 | 3 |

Every count matches the profiles of the same files. New headers were flagged exactly where expected: once for
`mdrfoi`, once for `foitext`, and three times for `device`.

Speed on a laptop, end to end (read, decode, split, write Parquet):

| File | Records | Time | Rate |
|---|---|---|---|
| `mdrfoithru2025` (86 columns, 6.8 GB) | 23,633,179 | 308 s | about 77,000 records/s |
| `foitextChange` (6 columns, 4.1 GB) | 8,025,234 | 34 s | about 236,000 records/s, 120 MB/s |

A full rebuild of all 42 files takes about 15 minutes, so the Python reader is fast enough (ADR 0003).

## Change data capture

From `analysis/cdc_questions.py`, run on the November 2026 files:

- Add files hold one month of new reports (all `DATE_ADDED` in October 2026); all are also in the current-year
  file.
- Change files hold one month of changes (`DATE_CHANGED` 2026-10-01 to 2026-10-31) to reports from any year:
  3,110,421 from the history file and 850,540 from the current year.
- A Change row is the whole record: 848,488 of 850,540 are identical, in all 85 columns, to the same report in
  the current-year file, which is rebuilt after the Change file.
- Compared with the June 2026 history file, Change rows differ mostly in reformatting (contact phone columns now
  left empty, reporter code columns), not in content.
- Device Change has 5,131 reports with more than one row; 3,352 rows are exact copies of another row apart from
  `DEVICE_SEQUENCE_NO`. Current-year and Add device files have one row per report.
- Narrative rows keep a stable `MDR_TEXT_KEY`.
- Deletions can't be observed yet; that needs a second month of files.

How silver uses this is proposed in ADR 0005.

## What changed in the plan

- The record rejoining rule became "split at CRLF" instead of a field-count heuristic.
- DuckDB and Polars readers aren't needed for bronze; the streaming Python reader is fast enough.
- The device schema is handled by header name, because headers change when FDA rebuilds files.
- Silver can't merge device rows by key; it replaces a report's device rows as a set.

## Reproducing

```bash
uv run maude-lakehouse download device2025.zip deviceadd.zip devicechange.zip   # and the other files above
uv run maude-lakehouse profile data/raw/device/sha256-*.zip --out-dir metadata/profiles/device
uv run maude-lakehouse parse --pending
uv run --with duckdb python analysis/cdc_questions.py > metadata/cdc_findings.md
```

Results depend on the files FDA publishes that month. The manifest (`metadata/ingestion.db`) records which
versions were used.

## Open questions

- Does a Change file send all of a report's devices and narratives, or only the changed ones? (ADR 0005)
- What are the 19 `mdrfoi` and 195 `device` Change keys that appear in no other file?
- Do reports ever disappear from the current-year file between months?
- Are the `foitext` 1996 to 2023 files, the patient files, and the problem-code files as clean as these?
