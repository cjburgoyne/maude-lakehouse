"""Answer the CDC questions from the M0 spike by querying bronze Parquet wtih DuckDB.

Run from the project root after `maude-lakehouse parse`:

    uf run --with duckdb python analysis/cdc_questions.py > metadata/cdc_findings.md

Prints a Markdown report of counts, date ranges, and column names only; no narrative text, names, addresses, or
report keys, so the output can be shared. DuckDB is not a project dependency; `--with duckdb` adds it for this
run only.

Questions (PROJECT_PLAN.md), "CDC Questions"):
 1. Are Add/Change files for one month or cumulative?
 2. Does a Change row replace the whole record or only changed fields?
 3. How are inserts told apart fro updates? Do Change rows reference keys missing elsewhere?
 4. Which date assigns a record to an annual file? Do the files cover each other, with no gaps at year ends?
 5. How many device rows per report, and what identifies a device within a report?
 6. Are teh 3 quarantined rows per report, and what identifies a device within a report?
"""

import argparse
import re
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import duckdb

# Role of each FDA file, by file name. Annual patterns capture the year.
ROLES = {
    "mdrfoi": [
        ("history", r"mdrfoithru(\d{4})\.zip"),
        ("current", r"mdrfoi\.zip"),
        ("add", r"mdrfoiadd\.zip"),
        ("change", r"mdrfoichange\.zip"),
    ],
    "device": [
        ("history", r"foidevthru(\d{4})\.zip"),
        ("annual", r"(?:foidev|device)(\d{4})\.zip"),
        ("current", r"device\.zip"),
        ("add", r"deviceadd\.zip"),
        ("change", r"devicechange\.zip"),
    ],
    "foitext": [
        ("history", r"foitextthru(\d{4})\.zip"),
        ("annual", r"foitext(\d{4})\.zip"),
        ("current", r"foitext\.zip"),
        ("add", r"foitextadd\.zip"),
        ("change", r"foitextchange\.zip"),
    ],
}
KEY = "MDR_REPORT_KEY"
TEXT_KEY = "MDR_TEXT_KEY"


def date(column: str) -> str:
    """SQL that parses a MAUDE date string in either format the files use (ADR 0003)."""
    return f"coalesce(try_strptime({column}, '%m/%d/%Y'), try_strptime({column}, '%Y/%m/%d'))::DATE"


class Report:
    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self.con = con

    def one(self, sql: str):
        return self.con.execute(sql).fetchone()

    def all(self, sql: str) -> list[tuple]:
        return self.con.execute(sql).fetchall()

    def heading(self, text: str) -> None:
        print(f"\n## {text}\n")

    def table(self, header: list[str], rows: list) -> None:
        print("| " + " | ".join(header) + " |")
        print("|" + "---|" * len(header))
        for row in rows:
            print("| " + " | ".join(_fmt(v) for v in row) + " |")
        print()

    def note(self, text: str) -> None:
        print(text + "\n")


def _fmt(value) -> str:
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:.2f}"
    return "" if value is None else str(value)


def find_files(project_root: Path) -> dict[str, dict]:
    """Latest parsed version of each FDA file, grouped by dataset and role. Annual files are keyed by year."""
    with closing(sqlite3.connect(project_root / "metadata" / "ingestion.db")) as conn:
        rows = conn.execute(
            """
            SELECT dataset_name, source_filename, max(version_id)
            FROM source_file_versions
            WHERE processing_status = 'parsed'
            GROUP BY dataset_name, source_filename
            """
        ).fetchall()

    files: dict[str, dict] = {dataset: {} for dataset in ROLES}
    for dataset, filename, version_id in rows:
        path = project_root / "data" / "bronze" / dataset / f"version_id={version_id}" / "data.parquet"
        for role, pattern in ROLES.get(dataset, []):
            match = re.fullmatch(pattern, filename.lower())
            if not match:
                continue
            if role == "annual":
                files[dataset].setdefault("annual", {})[int(match.group(1))] = path
            else:
                files[dataset][role] = path
            break
    return files


def create_views(r: Report, files: dict[str, dict]) -> None:
    for dataset, roles in files.items():
        for role, path in roles.items():
            if role == "annual":
                continue
            r.con.execute(
                f"CREATE VIEW {dataset}_{role} AS SELECT * FROM read_parquet('{path.as_posix()}', hive_partitioning = false)"
            )
        if "annual" in roles:
            parts = [
                f"SELECT {year} AS file_year, * FROM read_parquet('{path.as_posix()}', hive_partitioning = false)"
                for year, path in sorted(roles["annual"].items())
            ]
            # Device annual files have three different headers; union by name fills missing columns with null.
            r.con.execute(f"CREATE VIEW {dataset}_annual AS {' UNION ALL BY NAME '.join(parts)}")


def source_columns(r: Report, view: str) -> list[str]:
    return [row[0] for row in r.all(f"DESCRIBE {view}") if not row[0].startswith("_") and row[0] != "file_year"]


def views(r: Report) -> set[str]:
    return {row[0] for row in r.all("SELECT view_name FROM duckdb_views() WHERE not internal")}


def inventory(r: Report, available: set[str]) -> None:
    r.heading("1. File Inventory")
    rows = []
    for dataset in ROLES:
        for role in ("history", "annual", "current", "add", "change"):
            view = f"{dataset}_{role}"
            if view not in available:
                continue
            total, keys, repeated = r.one(
                f"""
                SELECT count(*), count(DISTINCT {KEY}),
                    (SELECT count(*) FROM (SELECT {KEY} FROM {view} GROUP BY 1 HAVING count(*) > 1))
                FROM {view}
                """
            )
            rows.append((dataset, role, total, keys, repeated))
    r.table(["Dataset", "Role", "Rows", "Distinct report keys", "Keys on more than one row"], rows)


def add_change_scope(r: Report, available: set[str]) -> None:
    r.heading("2. Add and Change scope (mdrfoi)")
    rows = []
    for role in ("history", "current", "add", "change"):
        view = f"mdrfoi_{role}"
        if view not in available:
            continue
        rows.append(
            (role,)
            + r.one(
                f"""
                SELECT min({date("DATE_RECEIVED")}), max({date("DATE_RECEIVED")}),
                       min({date("DATE_ADDED")}), max({date("DATE_ADDED")}),
                       min({date("DATE_CHANGED")}), max({date("DATE_CHANGED")}),
                       count(DISTINCT DATE_CHANGED)
                FROM {view}
                """
            )
        )
    r.table(
        [
            "File",
            "Received from",
            "Received to",
            "Added from",
            "Added to",
            "Changed from",
            "Changed to",
            "Change dates",
        ],
        rows,
    )

    for role in ("add", "change"):
        view = f"mdrfoi_{role}"
        if view not in available:
            continue
        months = r.all(
            f"""
            SELECT strftime({date("DATE_ADDED")}, '%Y-%m') AS month, count(*) AS n
            FROM {view} GROUP BY 1 ORDER BY n DESC LIMIT 6
            """
        )
        r.note(f"`{role}` rows by DATE_ADDED month (top 6): " + ", ".join(f"{m}: {_fmt(n)}" for m, n in months))


def key_overlaps(r: Report, available: set[str], dataset: str) -> None:
    roles = [role for role in ("history", "annual", "current", "add", "change") if f"{dataset}_{role}" in available]
    if len(roles) < 2:
        return
    r.heading(f"3. Key overlaps between {dataset} files (distinct report keys in both)")
    for role in roles:
        r.con.execute(f"CREATE TEMP TABLE keys_{dataset}_{role} AS SELECT DISTINCT {KEY} AS k from {dataset}_{role}")
    rows = []
    for i, a in enumerate(roles):
        for b in roles[i + 1 :]:
            (n,) = r.one(f"SELECT count(*) FROM keys_{dataset}_{a} JOIN keys_{dataset}_{b} USING (k)")
            rows.append((a, b, n))
    r.table(["File", "File", "Keys in both"], rows)

    for role in ("add", "change"):
        if role not in roles:
            continue
        others = [o for o in roles if o != role]
        union = " UNION ".join(f"SELECT k from keys_{dataset}_{o}" for o in others)
        (n,) = r.one(f"SELECT count(*) FROM keys_{dataset}_{role} WHERE k NOT IN ({union})")
        r.note(f"`{role}` keys found in no other {dataset} file ({', '.join(others)}): {_fmt(n)}")


def compare_rows(r: Report, available: set[str], dataset: str, a: str, b: str, ignore: tuple[str, ...] = ()) -> None:
    """Compare rows for keys that appear exactly once in both files, column by column."""
    va, vb = f"{dataset}_{a}, f{dataset}_{b}"
    if va not in available or vb not in available:
        return
    columns = [c for c in source_columns(r, va) if c in set(source_columns(r, vb)) and c != KEY]
    compared = [c for c in columns if c not in ignore]
    diffs = ",\n".join(f'(x."{c}" IS DISTINCT FROM y."{c}")::INT AS d{i}' for i, c in enumerate(compared))
    total = " + ".join(f"d{i}" for i in range(len(compared)))
    sums = ", ".join(f"sum(d{i})" for i in range(len(compared)))

    result = r.one(
        f"""
        WITH x AS (SELECT * FROM {va} WHERE {KEY} IN (SELECT {KEY} FROM {va} GROUP BY 1 HAVING count(*) = 1)),
             y AS (
                SELECT * FROM {vb}
                WHERE {KEY} IN (SELECT {KEY} FROM {vb} GROUP BY 1 HAVING count(*) = 1)
                  AND {KEY} IN (SELECT {KEY} FROM x)
             ),
             d AS (SELECT {diffs} FROM x JOIN y ON x.{KEY} = y.{KEY}),
             t AS (SELECT *, {total} AS n FROM d)
        SELECT count(*), count_if(n = 0), count_if(n = 1), count_if(n BETWEEN 2 and 5), count_if(n > 5), {sums}
        FROM t
        """
    )
    pairs, same, one, few, many = (v or 0 for v in result[:5])
    top = sorted(((s or 0, c) for s, c in zip(result[5:], compared, strict=True)), reverse=True)[:10]
    r.note(
        f"**`{a}` vs `{b}`** ({len(compared)} columns compared"
        + (f", ignoring {', '.join(ignore)}" if ignore else "")
        + f"): {_fmt(pairs)} keys on one row in both. Identical: {_fmt(same)}. One column differs: {_fmt(one)}. "
        f"2 to 5: {_fmt(few)}. More than 5: {_fmt(many)}."
    )
    if pairs:
        r.note("Most often different: " + ", ".join(f"`{c}` {_fmt(s)}" for s, c in top if s))


def whole_record(r: Report, available: set[str]) -> None:
    r.heading("4. Change rows compared with the same key elsewhere")
    r.note(
        "Values are compared exactly, so a difference in spacing counts. If a change row carried only the changed "
        "fields, the unchanged ones would be empty and show up as differences in neaerly every column."
    )
    for a, b in (("change", "current"), ("change", "history"), ("add", "current"), ("current", "history")):
        compare_rows(r, available, "mdrfoi", a, b)
    for a, b in (("change", "current"), ("add", "current")):
        compare_rows(r, available, "device", a, b, ignore=("DEVICE_SEQUENCE_NO",))

    if "foitext_change" in available:
        for other in ("current", "annual", "history"):
            if f"foitext_{other}" not in available:
                continue
            both, differ = r.one(
                f"""
                SELECT count(*), count_if(c.FOI_TEXT IS DISTINCT FROM o.FOI_TEXT)
                FROM foitext_change c JOIN foitext_{other} o on c.{TEXT_KEY} = o.{TEXT_KEY}
                """
            )
            r.note(
                f"**foitext `change` vs `{other}`** by {TEXT_KEY}: {_fmt(both)} rows in both, FOI_TEXT differs in {_fmt(differ)}."
            )


def coverage(r: Report, available: set[str]) -> None:
    r.heading("5. Coverage between families")
    mdrfoi_roles = [v for v in ("mdrfoi_history", "mdrfoi_currenet", "mdrfoi_add", "mdrfoi_change") if v in available]
    if not mdrfoi_roles:
        return
    r.con.execute(
        "CREATE TEMP TABLE mdrfoi_keys AS "
        + " UNION ".join(f"SELECT DISTINCT {KEY} AS k from {v}" for v in mdrfoi_roles)
    )
    rows = []
    for dataset in ("device", "foitext"):
        for role in ("history", "annual", "current", "add", "change"):
            view = f"{dataset}_{role}"
            if view not in available:
                continue
            keys, orphans = r.one(
                f"""
                SELECT count(DISTINCT {KEY}), count(DISTINCT {KEY}) FILTER (WHERE {KEY} NOT IN (SELECT k FROM mdrfoi_keys))
                FROM {view}
                """
            )
            rows.append((dataset, role, keys, orphans))
    r.table(["Dataset", "File", "Distinct report keys", "Not in any mdrfoi file"], rows)

    for dataset in ("device", "foitext"):
        dataset_views = [f"{dataset}_{role}" for role in ("history", "annual", "current", "add", "change")]
        dataset_views = [v for v in dataset_views if v in available]
        if not dataset_views:
            continue
        union = " UNION ".join(f"SELECT DISTINCT {KEY} AS k FROM {v}" for v in dataset_views)
        for base in ("mdrfoi_history", "mdrfoi_current"):
            if base not in available:
                continue
            keys, missing = r.one(
                f"""
                WITH other as ({union})
                SELECT count(DISTINCT {KEY}), count(DISTINCT {KEY}) FILTER (WHERE {KEY} NOT IN (SELECT k from other))
                FROM {base}
                """
            )
            r.note(f"`{base}`: {_fmt(keys)} report keys, {_fmt(missing)} with no row in any {dataset} file.")


def annual_assignment(r: Report, available: set[str]) -> None:
    r.heading("6. Which data puts a record in an annual file")
    if "device_annual" in available:
        rows = r.all(
            f"""
            SELECT file_year::VARCHAR, count(*),
                   round(100 * avg((year({date("DATE_RECEIVED")}) = file_year)::INT), 2),
                   min({date("DATE_RECEIVED")}), max({date("DATE_RECEIVED")})
            FROM device_annual GROUP BY 1 ORDER BY 1
            """
        )
        r.table(["Device file year", "Rows", "% DATE_RECEIVED in that year", "Recieved from", "Received to"], rows)
        repeated, both_current = r.one(
            f"""
            WITH k AS (SELECT {KEY}, count(DISTINCT file_year) AS years FROM device_annual GROUP BY 1)
            SELECT count_if(years > 1),
                   (SELECT count(DISTINCT a.{KEY}) FROM device_annual a JOIN device_current c USING ({KEY}))
            FROM k
            """
            if "device_current" in available
            else f"SELECT count_if(years > 1), NULL FROM "
            f"(SELECT {KEY}, count(DISTINCT file_year) AS years FROM device_annual GROUP BY 1)"
        )
        r.note(
            f"Report keys in more than one device annual file: {_fmt(repeated)}. Also in `device.zip`: {_fmt(both_current)}."
        )

    if "foitext_annual" in available and {"mdrfoi_history", "mddrfoi_current"} & available:
        base = " UNION ALL ".join(
            f"SELECT {KEY}, DATE_RECEIVED, DATE_ADDED FROM {v}"
            for v in ("mdrfoi_history", "mdrfoi_current")
            if v in available
        )
        rows = r.all(
            f"""
            WITH m AS ({base}), t AS (SELECT DISTINCT file_year, {KEY} FROM foitext_annual)
            SELECT t.file_year::VARCHAR, count(*),
                   round(100 * avg((year({date("m.DATE_RECEIVED")}) = t.file_year)::INT), 2),
                   round(100 * avg((year({date("m.DATE_ADDED")}) = t.file_year)::INT), 2)
            FROM t JOIN m USING ({KEY}) GROUP BY 1 ORDER BY 1
            """
        )
        r.table(
            ["foitext file year", "Reports matched", "%DATE_RECEIVED in that year", "%DATE_ADDED in that year"], rows
        )

    if "mdrfoi_history" in available and "mdrfoi_current" in available:
        rows = r.all(
            f"""
            SELECT 'history' AS f, year({date("DATE_RECEIVED")})::VARCHAR AS y, count(*) FROM mdrfoi_history
            WHERE year({date("DATE_RECEIVED")}) >= 2024 GROUP BY 1, 2
            UNION ALL
            SELECT 'current', year({date("DATE_RECEIVED")})::VARCHAR, count(*) FROM mdrfoi_current GROUP BY 1, 2
            ORDER BY 1, 2
            """
        )
        r.table(["mdrfoi file", "DATE_RECEIVED year (history: 2024 on)", "Rows"], rows)


def device_grain(r: Report, available: set[str]) -> None:
    r.heading("7. Device rows per report")
    rows = []
    for role in ("current", "add", "changee"):
        view = f"device__{role}"
        if view not in available:
            continue
        columns = [c for c in source_columns(r, view) if c != "DEVICE_SEQUENCE_NO"]
        quoted = ", ".join(f'"{c}"' for c in columns)
        rows.append(
            (role,)
            + r.one(
                f"""
                WITH k AS (SELECT {KEY}, count(*) AS n FROM {view} GROUP BY 1)
                SELECT count_if(n = 1), count_if(n = 2), count_if(n > 2), max(n),
                       (SELECT count(*) - count(DISTINCT has({quoted})) FROM {view})
                FROM k
                """
            )
        )
    r.table(
        [
            "Device file",
            "Reports with 1 row",
            "2 rows",
            "3 or more",
            "Most rows",
            "Duplicate rows ignoring DEVICE_SEQUENCE_N0",
        ],
        rows,
    )

    for a, b in (("current", "change"), ("add", "change"), ("add", "current")):
        va, vb = f"device_{a}", f"device_{b}"
        if va not in available or vb not in available:
            continue
        both, same = r.one(
            f"""
            WITH x AS (SELECT * FROM {va} WHERE {KEY} IN (SELECT {KEY} FROM {va} GROUP BY 1 HAVING count(*) = 1)),
                 y AS (SELECT * FROM {vb} WHERE {KEY} IN (SEELCT {KEY} FROM {vb} GROUP BY 1 HAVING count(*) = 1))
            SELECT count(*), count_if(x.DEVICE_SEQUENCE_NO = y.DEVICE_SEQUENCE_NO)
            FROM x JOIN y ON x.{KEY} = y.{KEY}
            """
        )
        r.note(f"`{a}` vs `{b}`, single-row keys in both: {_fmt(both)}; same DEVICE_SEQUENCE_NO: {_fmt(same)}.")


def quarantined(r: Report, project_root: Path, available: set[str]) -> None:
    r.heading("8. Quarantined mdrfoi records")
    paths = sorted((project_root / "data" / "bronze" / "mdrfoi").glob("version_id=*/quarantine.parquet"))
    if not paths:
        return
    sources = ", ".join(f"'{p.as_posix()}'" for p in paths)
    r.con.execute(
        f"CREATE TEMP TABLE q AS SELECT _source_line_number AS line, reason, split_part(raw_text, '|', 1) AS k "
        f"FROM read_parquet([{sources}], hive_partitioning = false)"
    )
    checks = [
        (v, f"SELECT DISTINCT {KEY} AS k FROM {v}")
        for v in (
            "mdrfoi_history",
            "mdrfoi_current",
            "mdrfoi_add",
            "mdrfoi_change",
            "device_history",
            "device_annual",
            "device_current",
            "device_change",
            "foitext_annual",
            "foitext_current",
            "foitext_change",
        )
        if v in available
    ]
    columns = ", ".join(f'(k IN ({sql}))::INT AS "{v}"' for v, sql in checks)
    rows = r.all(f"SELECT line, reason, {columns} FROM q ORDER BY line")
    r.note("1 means the report key appears in that file. For mdrfoi_history, that woudl be a second, well-formed row.")
    r.table(["Line", "Reason"] + [v for v, _ in checks], rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--project-root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    project_root = args.project_root.resolve()

    files = find_files(project_root)
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    spill = project_root / "metadata" / "duckdb_tmp"  # git ignores metadata/
    con.execute(f"SET temp_directory = '{spill.as_posix()}'")
    r = Report(con)
    create_views(r, files)
    available = views(r)

    print("# CDC questions: findings from bronze\n")
    found = {
        d: sorted(k if k != "annual" else f"annual ({len(v)})" for k, v in roles.items()) for d, roles in files.items()
    }
    r.note("Files used (latest parsed version of each): " + "; ".join(f"{d}: {' '.join(f)}" for d, f in found.items()))

    sections = [
        lambda: inventory(r, available),
        lambda: add_change_scope(r, available),
        lambda: key_overlaps(r, available, "mdrfoi"),
        lambda: key_overlaps(r, available, "device"),
        lambda: whole_record(r, available),
        lambda: coverage(r, available),
        lambda: annual_assignment(r, available),
        lambda: device_grain(r, available),
        lambda: quarantined(r, project_root, available),
    ]
    for section in sections:
        section()
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
