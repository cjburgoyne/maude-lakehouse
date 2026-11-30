"""Tests for maude_lakehouse.bronze.parse and bronze.writer.

Each test lands a small zip into a project folder under tmp_path, then parses it. No FDA data or network access.
"""

import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from zipfile import ZipFile

import pyarrow.parquet as pq
import pytest

from maude_lakehouse.bronze import parse, writer
from maude_lakehouse.bronze.parse import parse_version, parse_versions
from maude_lakehouse.cli import main
from maude_lakehouse.ingestion.landing import land_file

CLEAN = b"MDR_REPORT_KEY|TEXT\r\n1|hello\r\n2|first\nsecond\r\n3|caf\xe9\r\n"
MIXED = b"MDR_REPORT_KEY|TEXT\r\n1|ok\r\n2|too|many\r\n3|bad \x81 byte\r\n4\r\n5|fine\r\n"


@pytest.fixture
def project_root(tmp_path: Path) -> Path:
    root = tmp_path / "project"
    root.mkdir()
    return root


def land(project_root: Path, content: bytes, name: str = "foitextadd.zip", dataset: str = "foitext", **members):
    source = project_root.parent / name
    with ZipFile(source, "w") as archive:
        for member, data in (members or {name.replace(".zip", ".txt"): content}).items():
            archive.writestr(member, data)
    return land_file(source, dataset, project_root)["version_id"]


def rows(project_root: Path, table: str) -> list[sqlite3.Row]:
    with closing(sqlite3.connect(project_root / "metadata" / "ingestion.db")) as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute(f"SELECT * FROM {table}").fetchall()


def output(project_root: Path, result: dict, name: str):
    return pq.read_table(project_root / result["output"] / name)


def test_clean_file_goes_to_bronze_with_lineage(project_root):
    version_id = land(project_root, CLEAN)

    result = parse_version(project_root, version_id)

    assert result["status"] == "parsed"
    assert result["output"] == f"data/bronze/foitext/version_id={version_id}"
    assert (result["lines_read"], result["records_read"], result["bronze_rows"], result["quarantine_rows"]) == (
        5,
        3,
        3,
        0,
    )
    data = output(project_root, result, "data.parquet").to_pylist()
    assert [r["TEXT"] for r in data] == ["hello", "first\nsecond", "café"]
    assert [r["_source_line_number"] for r in data] == [2, 3, 5]
    assert [r["_source_line_count"] for r in data] == [1, 2, 1]
    assert [r["_source_encoding"] for r in data] == ["utf-8", "utf-8", "cp1252"]
    assert data[0]["_source_version_id"] == version_id
    assert data[0]["_source_member"] == "foitextadd.txt"
    assert len(data[0]["_source_sha256"]) == 64
    assert output(project_root, result, "quarantine.parquet").num_rows == 0


def test_all_columns_are_strings_and_header_is_in_metadata(project_root):
    result = parse_version(project_root, land(project_root, b"A|UDI-DI\r\n1|\r\n"))
    table = output(project_root, result, "data.parquet")

    assert table.schema.field("UDI-DI").type == "string"
    assert table.column("UDI-DI").to_pylist() == [""]  # empty stays empty, not null
    assert json.loads(table.schema.metadata[writer.HEADER_METADATA_KEY]) == ["A", "UDI-DI"]


def test_malformed_records_are_quarantined(project_root):
    result = parse_version(project_root, land(project_root, MIXED))

    assert result["status"] == "parsed"
    assert (result["records_read"], result["bronze_rows"], result["quarantine_rows"]) == (5, 2, 3)
    quarantine = output(project_root, result, "quarantine.parquet").to_pylist()
    assert [(q["_source_line_number"], q["reason"]) for q in quarantine] == [
        (3, "too_many_fields"),
        (4, "decode_error"),
        (5, "too_few_fields"),
    ]
    too_many, bad_bytes, too_few = quarantine
    assert (too_many["field_count"], too_many["expected_field_count"]) == (3, 2)
    assert too_many["raw_text"] == "2|too|many"
    assert bad_bytes["raw_bytes"] == b"3|bad \x81 byte"
    assert bad_bytes["raw_text"] is None
    assert bad_bytes["_source_encoding"] is None
    assert bad_bytes["field_count"] is None
    assert too_few["raw_text"] == "4"


def test_manifest_records_header_parse_and_status(project_root):
    version_id = land(project_root, MIXED)

    parse_version(project_root, version_id)

    (version,) = rows(project_root, "source_file_versions")
    assert version["processing_status"] == "parsed"
    assert version["processed_at"] is not None
    (parse_row,) = rows(project_root, "bronze_parses")
    assert parse_row["status"] == "parsed"
    assert (parse_row["records_read"], parse_row["bronze_rows"], parse_row["quarantine_rows"]) == (5, 2, 3)
    assert parse_row["parser_version"]
    headers = rows(project_root, "source_file_headers")
    assert [(h["position"], h["column_name"]) for h in headers] == [(1, "MDR_REPORT_KEY"), (2, "TEXT")]


def test_reparse_replaces_output(project_root):
    version_id = land(project_root, CLEAN)
    first = parse_version(project_root, version_id)

    second = parse_version(project_root, version_id)

    assert output(project_root, second, "data.parquet").num_rows == 3  # not 6
    assert len(rows(project_root, "bronze_parses")) == 2
    assert len(rows(project_root, "source_file_headers")) == 2  # replaced, not appended
    leftovers = [p.name for p in (project_root / first["output"]).parent.iterdir()]
    assert leftovers == [f"version_id={version_id}"]


def test_new_header_is_flagged_against_other_versions(project_root):
    first = parse_version(project_root, land(project_root, b"A|B\r\n1|x\r\n", name="device2001.zip", dataset="device"))
    same = parse_version(project_root, land(project_root, b"A|B\r\n2|y\r\n", name="device2002.zip", dataset="device"))
    changed = parse_version(
        project_root, land(project_root, b"A|B|C\r\n3|y|z\r\n", name="device2013.zip", dataset="device")
    )

    assert [first["new_header"], same["new_header"], changed["new_header"]] == [True, False, True]
    assert changed["status"] == "parsed"  # flagged, not failed


@pytest.mark.parametrize(
    ("content", "members", "message"),
    [
        (b"A|B\n1|x\n", None, "CRLF"),
        (b"A|B|A\r\n1|2|3\r\n", None, "duplicate"),
        (b"A|_source_member\r\n1|x\r\n", None, "reserved"),
        (None, {"a.txt": b"A\r\n", "b.txt": b"A\r\n"}, "found 2"),
    ],
)
def test_unparsable_version_fails_without_output(project_root, content, members, message):
    version_id = land(project_root, content, **(members or {}))

    result = parse_version(project_root, version_id)

    assert result["status"] == "failed"
    assert message in result["error"]
    assert "output" not in result
    assert not (project_root / "data" / "bronze").exists()
    assert rows(project_root, "source_file_versions")[0]["processing_status"] == "failed"
    assert rows(project_root, "bronze_parses")[0]["error"] == result["error"]


def test_failed_reparse_keeps_earlier_output(project_root, monkeypatch):
    version_id = land(project_root, CLEAN)
    good = parse_version(project_root, version_id)

    def broken(counts, lines_spanned):
        raise parse.ParseError("Record count mismatch: simulated")

    monkeypatch.setattr(parse, "_reconcile", broken)
    result = parse_version(project_root, version_id)

    assert result["status"] == "failed"
    assert output(project_root, good, "data.parquet").num_rows == 3
    assert len(list((project_root / good["output"]).parent.iterdir())) == 1  # temporary folder removed


def test_small_batches_give_the_same_result(project_root, monkeypatch):
    monkeypatch.setattr(writer, "BATCH_ROWS", 2)
    content = b"A|B\r\n" + b"".join(f"{i}|x\r\n".encode() for i in range(7)) + b"bad\r\n"

    result = parse_version(project_root, land(project_root, content))

    data = pq.ParquetFile(project_root / result["output"] / "data.parquet")
    assert data.metadata.num_row_groups > 1
    assert [r["A"] for r in data.read().to_pylist()] == [str(i) for i in range(7)]
    assert output(project_root, result, "quarantine.parquet").num_rows == 1


def test_parse_versions_selects_pending_and_dataset(project_root):
    device = land(project_root, b"A\r\n1\r\n", name="device2001.zip", dataset="device")
    foitext = land(project_root, b"A\r\n1\r\n", name="foitext2001.zip", dataset="foitext")

    assert [r["version_id"] for r in parse_versions(project_root, pending_only=True, dataset_name="device")] == [device]
    assert [r["version_id"] for r in parse_versions(project_root, pending_only=True)] == [foitext]
    assert parse_versions(project_root, pending_only=True) == []
    with pytest.raises(ValueError, match="99"):
        parse_versions(project_root, version_ids=[99])


def test_parse_command_prints_json_and_sets_exit_code(project_root, capsys):
    good = land(project_root, CLEAN)
    bad = land(project_root, b"A|B\n1|x\n", name="foitextchange.zip")

    exit_code = main(["parse", str(good), str(bad), "--project-root", str(project_root)])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert [r["status"] for r in json.loads(captured.out)] == ["parsed", "failed"]
    assert captured.err == ""  # no progress bar when stderr isn't a terminal


def test_parse_command_needs_a_selection(project_root, capsys):
    assert main(["parse", "--project-root", str(project_root)]) == 2
    assert "--pending" in capsys.readouterr().err


def test_parse_progress_bar_goes_to_stderr(project_root, capsys, monkeypatch):
    version_id = land(project_root, CLEAN)
    monkeypatch.setattr(sys.stderr, "isatty", lambda: True)

    result = parse_version(project_root, version_id, progress=True)

    assert result["status"] == "parsed"
    assert "foitextadd.txt" in capsys.readouterr().err


def test_failed_swap_puts_earlier_output_back(project_root, monkeypatch):
    version_id = land(project_root, CLEAN)
    good = parse_version(project_root, version_id)
    original_rename = Path.rename

    def rename(self, target):
        if self.name.endswith(".tmp"):  # the new output moving into place
            raise PermissionError("simulated lock on the output folder")
        return original_rename(self, target)

    monkeypatch.setattr(Path, "rename", rename)
    result = parse_version(project_root, version_id)

    assert result["status"] == "failed"
    assert "simulated lock" in result["error"]
    assert output(project_root, good, "data.parquet").num_rows == 3
    assert [p.name for p in (project_root / good["output"]).parent.iterdir()] == [f"version_id={version_id}"]


def test_unexpected_error_fails_only_that_version(project_root, monkeypatch):
    first = land(project_root, CLEAN)
    second = land(project_root, b"A|B\r\n1|x\r\n", name="foitextchange.zip")
    original_add = writer.BronzeWriter.add

    def add(self, record):
        if self._constants["version_id"] == first:
            raise RuntimeError("simulated bug")
        original_add(self, record)

    monkeypatch.setattr(writer.BronzeWriter, "add", add)
    results = parse_versions(project_root, pending_only=True)

    assert [(r["version_id"], r["status"]) for r in results] == [(first, "failed"), (second, "parsed")]
    assert results[0]["error"] == "RuntimeError: simulated bug"
    assert not (project_root / "data" / "bronze" / "foitext" / f"version_id={first}").exists()


def test_pending_includes_failed_versions(project_root, monkeypatch):
    version_id = land(project_root, CLEAN)

    def broken(counts, lines_spanned):
        raise parse.ParseError("Record count mismatch: simulated")

    monkeypatch.setattr(parse, "_reconcile", broken)
    assert parse_versions(project_root, pending_only=True)[0]["status"] == "failed"

    monkeypatch.undo()
    retried = parse_versions(project_root, pending_only=True)

    assert [(r["version_id"], r["status"]) for r in retried] == [(version_id, "parsed")]
    assert parse_versions(project_root, pending_only=True) == []


def test_parser_version_is_recorded_in_lineage_and_manifest(project_root):
    result = parse_version(project_root, land(project_root, CLEAN))

    data = output(project_root, result, "data.parquet").to_pylist()
    assert {r["_parser_version"] for r in data} == {parse.PARSER_VERSION}
    assert rows(project_root, "bronze_parses")[0]["parser_version"] == parse.PARSER_VERSION
