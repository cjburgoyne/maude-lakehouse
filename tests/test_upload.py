"""Tests for maude_lakehouse.bronze.upload and the upload command.

A stand-in volume client keeps files in memory, so no Databricks workspace or network access is needed.
"""

import io
import json
import sqlite3
import sys
from pathlib import Path
from zipfile import ZipFile

import pytest

from maude_lakehouse.bronze import upload
from maude_lakehouse.bronze.parse import parse_version
from maude_lakehouse.cli import build_parser, main, run_upload
from maude_lakehouse.ingestion import manifest
from maude_lakehouse.ingestion.landing import land_file

CLEAN = b"MDR_REPORT_KEY|TEXT\r\n1|hello\r\n2|world\r\n"
VOLUME = "/Volumes/maude_lakehouse/bronze/files"


class FakeVolume:
    """In-memory volume. fail_on makes writes to paths ending with that text raise; short_by truncates them."""

    def __init__(self, fail_on: str | None = None, short_by: int = 0):
        self.files: dict[str, bytes] = {}
        self.calls: list[tuple[str, str]] = []
        self.fail_on = fail_on
        self.short_by = short_by

    def put(self, remote_path, contents):
        self.calls.append(("put", remote_path))
        if self.fail_on and remote_path.endswith(self.fail_on):
            raise ConnectionError("network down")
        data = contents.read()
        self.files[remote_path] = data[: len(data) - self.short_by] if self.short_by else data

    def size(self, remote_path):
        return len(self.files[remote_path]) if remote_path in self.files else None

    def remove(self, remote_path):
        self.calls.append(("remove", remote_path))
        self.files.pop(remote_path, None)


@pytest.fixture
def project_root(tmp_path: Path) -> Path:
    root = tmp_path / "project"
    root.mkdir()
    return root


def parsed(project_root: Path, name: str = "foitextadd.zip", dataset: str = "foitext", content: bytes = CLEAN) -> int:
    """Land and parse a small zip; return its version id."""
    source = project_root.parent / name
    with ZipFile(source, "w") as archive:
        archive.writestr(name.replace(".zip", ".txt"), content)
    version_id = land_file(source, dataset, project_root)["version_id"]
    assert parse_version(project_root, version_id)["status"] == "parsed"
    return version_id


def target(dataset: str, version_id: int) -> str:
    return f"{VOLUME}/{dataset}/version_id={version_id}"


def marker(volume: FakeVolume, dataset: str, version_id: int) -> dict:
    return json.loads(volume.files[f"{target(dataset, version_id)}/{upload.MARKER}"])


def uploads(project_root: Path) -> list[dict]:
    with manifest.connect(project_root / "metadata" / "ingestion.db") as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute("SELECT * FROM bronze_uploads ORDER BY upload_id")]


def test_upload_copies_bronze_files_then_writes_the_marker(project_root):
    version_id = parsed(project_root)
    volume = FakeVolume()

    (result,) = upload.upload_versions(project_root, volume, pending_only=True)

    base = target("foitext", version_id)
    assert result["status"] == "uploaded"
    assert result["target"] == base
    assert set(volume.files) == {f"{base}/data.parquet", f"{base}/quarantine.parquet", f"{base}/{upload.MARKER}"}
    puts = [path for action, path in volume.calls if action == "put"]
    assert puts[-1].endswith(upload.MARKER)  # the marker is written last
    assert volume.calls[0] == ("remove", f"{base}/{upload.MARKER}")  # and removed first


def test_only_bronze_files_are_copied(project_root):
    version_id = parsed(project_root)
    folder = project_root / "data" / "bronze" / "foitext" / f"version_id={version_id}"
    (folder / ".DS_Store").write_bytes(b"stray")

    volume = FakeVolume()
    upload.upload_versions(project_root, volume, version_ids=[version_id])

    assert not any(path.endswith(".DS_Store") for path in volume.files)


def test_marker_is_one_line_with_the_manifest_entry(project_root):
    version_id = parsed(project_root)
    volume = FakeVolume()

    upload.upload_versions(project_root, volume, pending_only=True)

    raw = volume.files[f"{target('foitext', version_id)}/{upload.MARKER}"]
    assert raw.count(b"\n") == 1
    assert raw.endswith(b"\n")  # JSON Lines, as read_files expects
    entry = marker(volume, "foitext", version_id)
    assert entry["version_id"] == version_id
    assert entry["dataset_name"] == "foitext"
    assert entry["source_filename"] == "foitextadd.zip"
    assert (entry["records_read"], entry["bronze_rows"], entry["quarantine_rows"]) == (2, 2, 0)
    assert entry["header"] == [{"member": "foitextadd.txt", "columns": ["MDR_REPORT_KEY", "TEXT"]}]
    assert [f["name"] for f in entry["files"]] == list(upload.BRONZE_FILES)
    assert "processing_status" not in entry


def test_upload_is_recorded_and_no_longer_pending(project_root):
    version_id = parsed(project_root)
    volume = FakeVolume()
    (result,) = upload.upload_versions(project_root, volume, pending_only=True)

    (row,) = uploads(project_root)
    assert (row["version_id"], row["status"], row["target_path"]) == (version_id, "uploaded", result["target"])
    assert row["bytes_uploaded"] == result["bytes"] > 0
    assert upload.upload_versions(project_root, volume, pending_only=True) == []


def test_reupload_replaces_the_files(project_root):
    version_id = parsed(project_root)
    volume = FakeVolume()
    upload.upload_versions(project_root, volume, version_ids=[version_id])
    volume.files[f"{target('foitext', version_id)}/data.parquet"] = b"old"

    (result,) = upload.upload_versions(project_root, volume, version_ids=[version_id])

    assert result["status"] == "uploaded"
    assert volume.files[f"{target('foitext', version_id)}/data.parquet"] != b"old"
    assert len(uploads(project_root)) == 2


def test_reparsed_version_is_pending_again(project_root):
    version_id = parsed(project_root)
    volume = FakeVolume()
    upload.upload_versions(project_root, volume, pending_only=True)

    parse_version(project_root, version_id)

    assert [r["version_id"] for r in upload.upload_versions(project_root, volume, pending_only=True)] == [version_id]


def test_size_mismatch_fails_without_a_marker(project_root):
    version_id = parsed(project_root)
    volume = FakeVolume(short_by=1)

    (result,) = upload.upload_versions(project_root, volume, pending_only=True)

    assert result["status"] == "failed"
    assert "Size check failed" in result["error"]
    assert f"{target('foitext', version_id)}/{upload.MARKER}" not in volume.files
    assert uploads(project_root)[0]["status"] == "failed"
    assert [
        r["version_id"] for r in manifest.find_uploadable(project_root / "metadata" / "ingestion.db", pending_only=True)
    ] == [version_id]


def test_one_failure_does_not_stop_the_rest(project_root):
    device = parsed(project_root, name="deviceadd.zip", dataset="device")
    text = parsed(project_root)
    volume = FakeVolume(fail_on=f"version_id={device}/data.parquet")

    results = upload.upload_versions(project_root, volume, pending_only=True)

    assert [(r["version_id"], r["status"]) for r in results] == [(device, "failed"), (text, "uploaded")]
    assert "ConnectionError: network down" in results[0]["error"]


def test_missing_local_output_fails_the_version(project_root):
    version_id = parsed(project_root)
    (project_root / "data" / "bronze" / "foitext" / f"version_id={version_id}" / "quarantine.parquet").unlink()

    (result,) = upload.upload_versions(project_root, FakeVolume(), pending_only=True)

    assert result["status"] == "failed"
    assert "quarantine.parquet" in result["error"]


def test_unparsed_ids_are_skipped(project_root):
    version_id = parsed(project_root)

    results = upload.upload_versions(project_root, FakeVolume(), version_ids=[version_id, 99])

    assert [(r["version_id"], r["status"]) for r in results] == [(version_id, "uploaded"), (99, "skipped")]


def test_dataset_filter(project_root):
    parsed(project_root, name="deviceadd.zip", dataset="device")
    text = parsed(project_root)

    results = upload.upload_versions(project_root, FakeVolume(), pending_only=True, dataset_name="foitext")

    assert [r["version_id"] for r in results] == [text]


def test_upload_command_prints_json_and_sets_exit_code(project_root, capsys):
    version_id = parsed(project_root)
    args = build_parser().parse_args(["upload", "--pending", "--project-root", str(project_root)])

    assert run_upload(args, client=FakeVolume()) == 0
    captured = capsys.readouterr()
    assert [r["status"] for r in json.loads(captured.out)] == ["uploaded"]
    assert captured.err == ""  # no progress bar when stderr isn't a terminal

    args = build_parser().parse_args(["upload", str(version_id), "--project-root", str(project_root)])
    assert run_upload(args, client=FakeVolume(fail_on="data.parquet")) == 1


def test_dry_run_uploads_nothing(project_root, capsys, monkeypatch):
    version_id = parsed(project_root)
    monkeypatch.setattr(upload, "make_volume_client", lambda profile: pytest.fail("dry run made a client"))

    assert main(["upload", "--pending", "--dry-run", "--project-root", str(project_root)]) == 0

    (planned,) = json.loads(capsys.readouterr().out)
    assert planned["target"] == target("foitext", version_id)
    assert uploads(project_root) == []


def test_upload_command_needs_a_selection(project_root, capsys):
    assert main(["upload", "--project-root", str(project_root)]) == 2
    assert "--pending" in capsys.readouterr().err


def test_missing_sdk_is_a_usage_error(project_root, capsys, monkeypatch):
    parsed(project_root)

    def no_sdk(profile):
        raise RuntimeError("The upload command needs the Databricks SDK: uv sync --extra databricks")

    monkeypatch.setattr(upload, "make_volume_client", no_sdk)

    assert main(["upload", "--pending", "--project-root", str(project_root)]) == 2
    assert "--extra databricks" in capsys.readouterr().err


def test_make_volume_client_without_the_sdk_says_how_to_install_it(monkeypatch):
    monkeypatch.setitem(sys.modules, "databricks.sdk", None)  # makes the import fail
    with pytest.raises(RuntimeError, match="--extra databricks"):
        upload.make_volume_client()


def test_sdk_client_maps_to_the_files_api(monkeypatch):
    sdk = pytest.importorskip("databricks.sdk")
    from databricks.sdk.errors import NotFound

    calls = []

    class Files:
        def upload(self, file_path, contents, *, overwrite=None):
            calls.append(("upload", file_path, contents.read(), overwrite))

        def get_metadata(self, file_path):
            if file_path.endswith("missing"):
                raise NotFound("no such file")
            return type("Metadata", (), {"content_length": 42})()

        def delete(self, file_path):
            calls.append(("delete", file_path))
            raise NotFound("no such file")

    class Workspace:
        def __init__(self, profile):
            calls.append(("profile", profile))
            self.files = Files()

    monkeypatch.setattr(sdk, "WorkspaceClient", Workspace)
    client = upload.make_volume_client("maude")

    client.put("/Volumes/x/a", io.BytesIO(b"abc"))
    assert client.size("/Volumes/x/a") == 42
    assert client.size("/Volumes/x/missing") is None
    client.remove("/Volumes/x/gone")  # a missing file is not an error
    assert calls == [("profile", "maude"), ("upload", "/Volumes/x/a", b"abc", True), ("delete", "/Volumes/x/gone")]


def test_upload_progress_bar_goes_to_stderr(project_root, capsys, monkeypatch):
    parsed(project_root)
    monkeypatch.setattr(sys.stderr, "isatty", lambda: True)

    upload.upload_versions(project_root, FakeVolume(), pending_only=True, progress=True)

    captured = capsys.readouterr()
    assert "foitext version" in captured.err
    assert captured.out == ""


def test_marker_name_is_visible_to_databricks_readers():
    """Databricks file readers skip names that start with "_" or ".", so read files would never see the marker."""
    assert not upload.MARKER.startswith(("_", "."))
