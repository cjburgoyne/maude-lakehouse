"""Tests for the upload records in the manifest: which parsed versions are pending upload (ADR 0006)."""

import sqlite3
from contextlib import closing

import pytest

from maude_lakehouse.ingestion import manifest

NOW = "2026-12-03T12:00:00+00:00"


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "metadata" / "ingestion.db"


def land(db_path, dataset, filename, sha256):
    """Register a landed version and return its id."""
    result = manifest.register_landing(
        db_path,
        dataset_name=dataset,
        source_filename=filename,
        source_url=None,
        object_path=f"data/raw/{dataset}/sha256-{sha256}.zip",
        sha256=sha256,
        file_size_bytes=100,
        observed_at=NOW,
    )
    return result["version_id"]


def parse(db_path, version_id, status="parsed", header=("A", "B")):
    """Record a parse of a version and return its parse_id."""
    manifest.record_parse(
        db_path,
        version_id=version_id,
        member="file.txt",
        header=list(header),
        parser_version="1",
        started_at=NOW,
        finished_at=NOW,
        status=status,
        lines_read=3 if status == "parsed" else None,
        records_read=2 if status == "parsed" else None,
        bronze_rows=2 if status == "parsed" else None,
        quarantine_rows=0 if status == "parsed" else None,
        error=None if status == "parsed" else "boom",
    )
    rows = manifest.find_uploadable(db_path, version_ids=[version_id])
    return rows[0]["parse_id"] if rows else None


def upload(db_path, version_id, parse_id, status="uploaded"):
    manifest.record_upload(
        db_path,
        version_id=version_id,
        parse_id=parse_id,
        target_path=f"/Volumes/maude_lakehouse/bronze/files/x/version_id={version_id}",
        started_at=NOW,
        finished_at=NOW,
        status=status,
        bytes_uploaded=10 if status == "uploaded" else None,
        error=None if status == "uploaded" else "network",
    )


def pending_ids(db_path, **filters):
    return [row["version_id"] for row in manifest.find_uploadable(db_path, pending_only=True, **filters)]


def test_parsed_version_is_pending_until_uploaded(db_path):
    version_id = land(db_path, "device", "deviceadd.zip", "a" * 64)
    parse_id = parse(db_path, version_id)
    assert pending_ids(db_path) == [version_id]

    upload(db_path, version_id, parse_id)
    assert pending_ids(db_path) == []
    assert [row["version_id"] for row in manifest.find_uploadable(db_path)] == [version_id]


def test_uploadable_row_carries_the_latest_parse(db_path):
    version_id = land(db_path, "device", "deviceadd.zip", "a" * 64)
    parse(db_path, version_id)
    (row,) = manifest.find_uploadable(db_path)
    assert row["dataset_name"] == "device"
    assert row["source_filename"] == "deviceadd.zip"
    assert row["parser_version"] == "1"
    assert (row["records_read"], row["bronze_rows"], row["quarantine_rows"]) == (2, 2, 0)


def test_reparse_after_upload_is_pending_again(db_path):
    version_id = land(db_path, "device", "deviceadd.zip", "a" * 64)
    first = parse(db_path, version_id)
    upload(db_path, version_id, first)

    second = parse(db_path, version_id)
    assert second != first
    assert pending_ids(db_path) == [version_id]


def test_failed_upload_stays_pending(db_path):
    version_id = land(db_path, "device", "deviceadd.zip", "a" * 64)
    parse_id = parse(db_path, version_id)
    upload(db_path, version_id, parse_id, status="failed")
    assert pending_ids(db_path) == [version_id]


def test_unparsed_and_failed_versions_are_not_uploadable(db_path):
    unparsed = land(db_path, "device", "deviceadd.zip", "a" * 64)
    failed = land(db_path, "device", "devicechange.zip", "b" * 64)
    parse(db_path, failed, status="failed")
    assert manifest.find_uploadable(db_path, version_ids=[unparsed, failed]) == []


def test_failed_reparse_holds_back_an_uploaded_version(db_path):
    version_id = land(db_path, "device", "deviceadd.zip", "a" * 64)
    parse(db_path, version_id)
    parse(db_path, version_id, status="failed")
    assert manifest.find_uploadable(db_path) == []


def test_filters_by_dataset_and_version_id(db_path):
    device = land(db_path, "device", "deviceadd.zip", "a" * 64)
    text = land(db_path, "foitext", "foitextadd.zip", "b" * 64)
    parse(db_path, device)
    parse(db_path, text)
    assert pending_ids(db_path) == [device, text]
    assert pending_ids(db_path, dataset_name="foitext") == [text]
    assert pending_ids(db_path, version_ids=[device]) == [device]


def test_version_header_lists_columns_in_order(db_path):
    version_id = land(db_path, "device", "deviceadd.zip", "a" * 64)
    parse(db_path, version_id, header=("MDR_REPORT_KEY", "BRAND_NAME", "MODEL_NUMBER"))
    assert manifest.version_header(db_path, version_id) == {
        "file.txt": ["MDR_REPORT_KEY", "BRAND_NAME", "MODEL_NUMBER"]
    }


def test_record_upload_rejects_unknown_status(db_path):
    version_id = land(db_path, "device", "deviceadd.zip", "a" * 64)
    parse_id = parse(db_path, version_id)
    with pytest.raises(ValueError, match="Unknown upload status"):
        upload(db_path, version_id, parse_id, status="done")


def test_missing_manifest_has_nothing_to_upload(tmp_path):
    assert manifest.find_uploadable(tmp_path / "none.db", pending_only=True) == []


def test_schema_uses_known_types_and_every_table_has_a_primary_key(db_path):
    """SQLite accepts typos such as IINTEGER or PRIMARY_KEY as part of a type name, silently."""
    manifest.initialize(db_path)
    with closing(sqlite3.connect(db_path)) as conn:
        tables = [name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
        assert "bronze_uploads" in tables
        for table in tables:
            columns = conn.execute(f"PRAGMA table_info({table})").fetchall()
            assert {column[2] for column in columns} <= {"INTEGER", "TEXT"}, table
            assert any(column[5] for column in columns), f"{table} has no primary key"
