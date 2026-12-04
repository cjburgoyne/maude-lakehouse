"""SQLite manifest of landed source files.

Six tables:
 - source_file_versions: one row per unique file content (dataset + SHA-256). Points at the stored artifact.
 - source_file_observations: one row each time a file is landed, including repeats of content already stored.
   This records that the FDA published a given file on a given date, even when its content hadn't changed.
 - source_file_checks: one row each time the downloader checks a URL, with the server's ETag, Last-Modified,
   and Content-Length, and whether the file was downloaded or skipped as unchanged (ADR 0004).
 - source_file_headers: the header of each parsed version, one row per column (ADR 0003, decision 9).
 - bronze_parses: one row per bronze parse of a version, with its record counts and outcome (ADR 0003).
 - bronze_uploads: one row per upload of a parsed version to the Databricks volume, tied to the parse it uploaded
   (ADR 0006), so a version re-parsed after its upload counts as pending again.
"""

import sqlite3
from collections.abc import Generator
from contextlib import closing, contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS source_file_versions (
    version_id INTEGER PRIMARY KEY,
    dataset_name TEXT NOT NULL,
    source_filename TEXT NOT NULL,
    source_url TEXT,
    object_path TEXT NOT NULL UNIQUE,
    sha256 TEXT NOT NULL,
    file_size_bytes INTEGER NOT NULL,
    landed_at TEXT NOT NULL,
    processing_status TEXT NOT NULL DEFAULT 'pending',
    processed_at TEXT,
    UNIQUE(dataset_name, sha256)
);

CREATE TABLE IF NOT EXISTS source_file_observations (
    observation_id INTEGER PRIMARY KEY,
    version_id INTEGER NOT NULL REFERENCES source_file_versions(version_id),
    source_filename TEXT NOT NULL,
    source_url TEXT,
    observed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS source_file_checks (
    check_id INTEGER PRIMARY KEY,
    source_url TEXT NOT NULL,
    checked_at TEXT NOT NULL,
    etag TEXT,
    last_modified TEXT,
    content_length INTEGER,
    action TEXT NOT NULL CHECK (action IN ('downloaded', 'unchanged')),
    version_id INTEGER REFERENCES source_file_versions(version_id)
);

CREATE INDEX IF NOT EXISTS source_file_checks_by_url ON source_file_checks (source_url, check_id);

CREATE TABLE IF NOT EXISTS source_file_headers (
    version_id INTEGER NOT NULL REFERENCES source_file_versions(version_id),
    member TEXT NOT NULL,
    position INTEGER NOT NULL,
    column_name TEXT NOT NULL,
    PRIMARY KEY (version_id, member, position)
);

CREATE TABLE IF NOT EXISTS bronze_parses (
    parse_id INTEGER PRIMARY KEY,
    version_id INTEGER NOT NULL REFERENCES source_file_versions(version_id),
    member TEXT,
    parser_version TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('parsed', 'failed')),
    lines_read INTEGER,
    records_read INTEGER,
    bronze_rows INTEGER,
    quarantine_rows INTEGER,
    new_header INTEGER,
    error TEXT
);

CREATE TABLE IF NOT EXISTS bronze_uploads (
    upload_id INTEGER PRIMARY_KEY,
    version_id INTEGER NOT NULL REFERENCES source_file_versions(version_id),
    parse_id INTEGER NOT NULL REFERENCES bronze_parses(parse_id),
    target_path TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('uploaded', 'failed')),
    bytes_uploaded INTEGER,
    error TEXT
);

CREATE INDEX IF NOT EXISTS bronze_uploads_by_parse ON bronze_uploads (parse_id, status);
"""


@contextmanager
def connect(db_path: Path) -> Generator[sqlite3.Connection]:
    """Open the manifest, commit on success, roll back on error, and always close the connection."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        with conn:  # transaction: commit or roll back
            yield conn


def initialize(db_path: Path) -> None:
    """Create the manifest tables if they don't exist."""
    with connect(db_path) as conn:
        conn.executescript(SCHEMA)


def register_landing(
    db_path: Path,
    *,
    dataset_name: str,
    source_filename: str,
    source_url: str | None,
    object_path: str,
    sha256: str,
    file_size_bytes: int,
    observed_at: str,
) -> dict:
    """Record a landed file in one transaction.

    Creates the version row if this content is new, and always adds an observation row.
    Returns the version_id and whether a new version was created.
    """

    initialize(db_path)

    with connect(db_path) as conn:
        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO source_file_versions (
                dataset_name, source_filename, source_url, object_path,
                sha256, file_size_bytes, landed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                dataset_name,
                source_filename,
                source_url,
                object_path,
                sha256,
                file_size_bytes,
                observed_at,
            ),
        )
        new_version = cursor.rowcount == 1

        (version_id,) = conn.execute(
            "SELECT version_id FROM source_file_versions WHERE dataset_name = ? AND sha256 = ?",
            (dataset_name, sha256),
        ).fetchone()

        conn.execute(
            """
            INSERT INTO source_file_observations (version_id, source_filename, source_url, observed_at)
            VALUES (?, ?, ?, ?)
            """,
            (version_id, source_filename, source_url, observed_at),
        )

    return {"version_id": version_id, "new_version": new_version}


def record_check(
    db_path: Path,
    *,
    source_url: str,
    checked_at: str,
    etag: str | None,
    last_modified: str | None,
    content_length: int | None,
    action: str,
    version_id: int | None,
) -> None:
    """Record one downloader check of a URL."""
    initialize(db_path)

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO source_file_checks (
                source_url, checked_at, etag, last_modified, content_length, action, version_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (source_url, checked_at, etag, last_modified, content_length, action, version_id),
        )


def last_download(db_path: Path, source_url: str) -> dict | None:
    """Return the most recent check of this URL that resulted in a download, or None."""
    if not db_path.exists():
        return None

    initialize(db_path)

    with connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            """
            SELECT * FROM source_file_checks
            WHERE source_url = ? AND action = 'downloaded'
            ORDER BY check_id DESC
            LIMIT 1
            """,
            (source_url,),
        ).fetchone()

    return dict(row) if row else None


def find_versions(
    db_path: Path,
    *,
    version_ids: list[int] | None = None,
    dataset_name: str | None = None,
    pending_only: bool = False,
) -> list[dict]:
    """Return source versions, oldest first, filtered by id and dataset.

    With pending_only, return only versions not yet parsed successfully: never parsed, or last parse failed.
    """
    if not db_path.exists():
        return []

    initialize(db_path)

    conditions, params = [], []
    if version_ids is not None:
        conditions.append(f"version_id IN ({', '.join('?' * len(version_ids))})")
        params += version_ids
    if dataset_name is not None:
        conditions.append("dataset_name = ?")
        params.append(dataset_name)
    if pending_only:
        conditions.append("processing_status != 'parsed'")
    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

    with connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(f"SELECT * FROM source_file_versions {where} ORDER BY version_id", params).fetchall()
    return [dict(row) for row in rows]


def record_parse(
    db_path: Path,
    *,
    version_id: int,
    member: str | None,
    header: list[str] | None,
    parser_version: str,
    started_at: str,
    finished_at: str,
    status: str,
    lines_read: int | None = None,
    records_read: int | None = None,
    bronze_rows: int | None = None,
    quarantine_rows: int | None = None,
    error: str | None = None,
) -> dict:
    """Record one bronze parse in one transaction.

    Stores the header (replacing any earlier one for this version and member), adds a bronze_parses row, and sets
    the version's processing_status. new_header is true when no other version of the dataset has the same
    columns in the same order; it is None when the parse failed before reading a header.
    """
    if status not in ("parsed", "failed"):
        raise ValueError(f"Unknown parse status: {status!r}")
    initialize(db_path)

    with connect(db_path) as conn:
        (dataset_name,) = conn.execute(
            "SELECT dataset_name FROM source_file_versions WHERE version_id = ?", (version_id,)
        ).fetchone()

        new_header = None
        if header is not None and member is not None:
            new_header = tuple(header) not in _other_headers(conn, dataset_name, version_id)
            conn.execute("DELETE FROM source_file_headers WHERE version_id = ? AND member = ?", (version_id, member))
            conn.executemany(
                "INSERT INTO source_file_headers (version_id, member, position, column_name) VALUES (?, ?, ?, ?)",
                [(version_id, member, position, name) for position, name in enumerate(header, start=1)],
            )

        conn.execute(
            """
            INSERT INTO bronze_parses (
                version_id, member, parser_version, started_at, finished_at, status,
                lines_read, records_read, bronze_rows, quarantine_rows, new_header, error
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                version_id,
                member,
                parser_version,
                started_at,
                finished_at,
                status,
                lines_read,
                records_read,
                bronze_rows,
                quarantine_rows,
                new_header,
                error,
            ),
        )
        conn.execute(
            "UPDATE source_file_versions SET processing_status = ?, processed_at = ? WHERE version_id = ?",
            (status, finished_at, version_id),
        )

    return {"new_header": new_header}


def find_uploadable(
    db_path: Path,
    *,
    version_ids: list[int] | None = None,
    dataset_name: str | None = None,
    pending_only: bool = False,
) -> list[dict]:
    """Return parsed versions with their latest successful parse, oldest first, filtered by id and dataset.

    Only versions whose processing_status is 'parsed' qualify: a version whose last parse failed is left out until
    it parses again. With pending_only, return only versions whose latest parse has not been uploaded: never
    uploaded, re-parsed since the last upload, or the last upload of that parse failed.
    """
    if not db_path.exists():
        return []

    initialize(db_path)

    conditions, params = ["v.processing_status = 'parsed'"], []
    if version_ids is not None:
        conditions.append(f"v.version_id IN ({', '.join('?' * len(version_ids))})")
        params += version_ids
    if dataset_name is not None:
        conditions.append("v.dataset_name = ?")
        params.append(dataset_name)
    if pending_only:
        conditions.append(
            "NOT EXISTS (SELECT 1 FROM bronze_uploads u WHERE u.parse_id = p.parse_id AND u.status = 'uploaded')"
        )

    with connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            f"""
            SELECT
                v.*,
                p.parse_id, p.parser_version, p.finished_at AS parsed_at,
                p.lines_read, p.records_read, p.bronze_rows, p.quarantine_rows
            FROM source_file_versions v
            JOIN bronze_parses p ON p.parse_id = (
                SELECT max(parse_id) FROM bronze_parses WHERE version_id = v.version_id AND status = 'parsed'
            )
            WHERE {" AND ".join(conditions)}
            ORDER BY v.version_id
            """,
            params,
        ).fetchall()
    return [dict(row) for row in rows]


def version_header(db_path: Path, version_id: int) -> dict[str, list[str]]:
    """The recorded header of a parsed version: column names in order, keyed by zip member."""
    initialize(db_path)

    with connect(db_path) as conn:
        rows = conn.execute(
            "SELECT member, column_name FROM source_file_headers WHERE version_id = ? ORDER BY member, position",
            (version_id,),
        ).fetchall()
    header: dict[str, list[str]] = {}
    for member, name in rows:
        header.setdefault(member, []).append(name)
    return header


def record_upload(
    db_path: Path,
    *,
    version_id: int,
    parse_id: int,
    target_path: str,
    started_at: str,
    finished_at: str,
    status: str,
    bytes_uploaded: int | None = None,
    error: str | None = None,
) -> None:
    """Record one upload of a parsed version to the Databricks volume."""
    if status not in ("uploaded", "failed"):
        raise ValueError(f"Unknown upload status: {status!r}")
    initialize(db_path)

    with connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO bronze_uploads (
                version_id, parse_id, target_path, started_at, finished_at, status, bytes_uploaded, error
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (version_id, parse_id, target_path, started_at, finished_at, status, bytes_uploaded, error),
        )


def _other_headers(conn: sqlite3.Connection, dataset_name: str, version_id: int) -> set[tuple[str, ...]]:
    """Headers recorded for other versions of the dataset, as tuples of column names."""
    rows = conn.execute(
        """
        SELECT h.version_id, h.member, h.column_name
        FROM source_file_headers h
        JOIN source_file_versions v USING (version_id)
        WHERE v.dataset_name = ? AND h.version_id != ?
        ORDER BY h.version_id, h.member, h.position
        """,
        (dataset_name, version_id),
    ).fetchall()

    headers: dict[tuple[int, str], list[str]] = {}
    for header_version, member, name in rows:
        headers.setdefault((header_version, member), []).append(name)
    return {tuple(names) for names in headers.values()}
