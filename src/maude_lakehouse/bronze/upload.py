"""Upload parsed bronze versions to a Unity Catalog volume (ADR 0006).

For each version, the upload:
 1. removes the version's completion marker, so a half-finished re-upload is never read as complete;
 2. copies data.parquet and quarantine.parquet, and nothing else, replacing any earlier copies;
 3. checks that each remote file has the same size as the local one;
 4. writes the completion marker, upload.json: the version's manifest entry (source file, parse counts, header)
    on one line, so Databricks can read every marker with read_files and rebuild the manifest as a view;
 5. records the upload in the manifest's bronze_uploads table.

The Databricks SDK is an optional extra (uv sync --extra databricks). Everything except make_volume_client works
without it, so the tests use a stand-in client and never need a workspace.
"""

import json
from contextlib import suppress
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from typing import BinaryIO, Protocol

from tqdm import tqdm

from maude_lakehouse import config
from maude_lakehouse.ingestion import manifest

BRONZE_FILES = ("data.parquet", "quarantine.parquet")
MARKER = "upload.json"  # not "_upload.json": Databricks file readers skip names starting with "_" or "."
DEFAULT_VOLUME = "/Volumes/maude_lakehouse/bronze/files"
DEFAULT_PROFILE = "maude"

# Manifest fields copied into the marker. Local-only fields (processing_status, processed_at) stay out.
MARKER_FIELDS = (
    "version_id",
    "dataset_name",
    "source_filename",
    "source_url",
    "sha256",
    "file_size_bytes",
    "landed_at",
    "parse_id",
    "parser_version",
    "parsed_at",
    "lines_read",
    "records_read",
    "bronze_rows",
    "quarantine_rows",
)


class VolumeClient(Protocol):
    """The four volume operations the upload needs. make_volume_client wraps the Databricks SDK."""

    def put(self, remote_path: str, contents: BinaryIO) -> None:
        """Write a file, replacing any existing one."""

    def size(self, remote_path: str) -> int | None:
        """Size in bytes, or None if the file doesn't exist."""

    def remove(self, remote_path: str) -> None:
        """Delete a file; a missing file is not an error."""


def make_volume_client(profile: str = DEFAULT_PROFILE) -> VolumeClient:
    """A VolumeClient for the workspace in this ~/.databrickscfg profile. Needs the Databricks extra."""
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.errors import NotFound
    except ImportError as exc:
        raise RuntimeError("The upload command needs the Databricks SDK: uv sync --extra databricks") from exc

    files = WorkspaceClient(profile=profile).files

    class _SDKVolumeClient:
        def put(self, remote_path: str, contents: BinaryIO) -> None:
            files.upload(remote_path, contents, overwrite=True)

        def size(self, remote_path: str) -> int | None:
            try:
                return files.get_metadata(remote_path).content_length
            except NotFound:
                return None

        def remove(self, remote_path: str) -> None:
            with suppress(NotFound):
                files.delete(remote_path)

    return _SDKVolumeClient()


def select_versions(
    project_root: Path,
    *,
    version_ids: list[int] | None = None,
    dataset_name: str | None = None,
    pending_only: bool = False,
) -> tuple[list[dict], list[int]]:
    """Versions to upload, and any requested ids that can't be uploaded because they aren't parsed."""
    db_path = config.manifest_path(project_root)
    rows = manifest.find_uploadable(
        db_path, version_ids=version_ids or None, dataset_name=dataset_name, pending_only=pending_only
    )
    if not version_ids:
        return rows, []
    parsed = {row["version_id"] for row in manifest.find_uploadable(db_path, version_ids=version_ids)}
    return rows, sorted(set(version_ids) - parsed)


def upload_version(project_root: Path, row: dict, client: VolumeClient, *, volume: str = DEFAULT_VOLUME) -> dict:
    """Upload one parsed version (a row from manifest.find_uploadable) and record the outcome."""
    project_root = project_root.resolve()
    db_path = config.manifest_path(project_root)
    version_id, dataset = row["version_id"], row["dataset_name"]
    local_dir = config.bronze_dir(project_root, dataset, version_id)
    target = f"{volume.rstrip('/')}/{dataset}/version_id={version_id}"
    started_at = _now()
    sizes: dict[str, int] = {}
    error = None

    try:
        missing = [name for name in BRONZE_FILES if not (local_dir / name).is_file()]
        if missing:
            raise FileNotFoundError(f"Missing bronze output in {local_dir}: {', '.join(missing)}")

        client.remove(f"{target}/{MARKER}")
        for name in BRONZE_FILES:
            local = local_dir / name
            with local.open("rb") as contents:
                client.put(f"{target}/{name}", contents)
            sizes[name] = local.stat().st_size
            remote_size = client.size(f"{target}/{name}")
            if remote_size != sizes[name]:
                raise ValueError(f"Size check failed for {name}: local {sizes[name]:,} bytes, remote {remote_size}")

        marker = _marker(db_path, row, sizes)
        client.put(f"{target}/{MARKER}", _as_stream(marker))
    except (FileNotFoundError, ValueError) as exc:  # this module's own checks; their messages say what failed
        error = str(exc)
    except Exception as exc:  # noqa: BLE001 - SDK, auth, and network errors fail only this version, not the batch
        error = f"{type(exc).__name__}: {exc}"

    status = "failed" if error else "uploaded"
    manifest.record_upload(
        db_path,
        version_id=version_id,
        parse_id=row["parse_id"],
        target_path=target,
        started_at=started_at,
        finished_at=_now(),
        status=status,
        bytes_uploaded=None if error else sum(sizes.values()),
        error=error,
    )
    result = {"version_id": version_id, "dataset": dataset, "status": status, "target": target}
    if error:
        result["error"] = error
    else:
        result["bytes"] = sum(sizes.values())
    return result


def upload_versions(
    project_root: Path,
    client: VolumeClient,
    *,
    version_ids: list[int] | None = None,
    dataset_name: str | None = None,
    pending_only: bool = False,
    volume: str = DEFAULT_VOLUME,
    progress: bool = False,
) -> list[dict]:
    """Upload the selected versions in order. One failure doesn't stop the rest.

    With progress=True, show a progress bar (one step per version) on stderr, if stderr is a terminal.
    """
    rows, not_parsed = select_versions(
        project_root, version_ids=version_ids, dataset_name=dataset_name, pending_only=pending_only
    )
    bar = tqdm(rows, desc="upload", unit="version", leave=False, disable=None if progress else True)
    results = []
    for row in bar:
        bar.set_postfix_str(f"{row['dataset_name']} version {row['version_id']}")
        results.append(upload_version(project_root, row, client, volume=volume))
    results += [{"version_id": v, "status": "skipped", "error": "not parsed successfully"} for v in not_parsed]
    return results


def _marker(db_path: Path, row: dict, sizes: dict[str, int]) -> dict:
    marker = {field: row[field] for field in MARKER_FIELDS}
    marker["header"] = [
        {"member": member, "columns": columns}
        for member, columns in manifest.version_header(db_path, row["version_id"]).items()
    ]
    marker["files"] = [{"name": name, "size_bytes": size} for name, size in sizes.items()]
    marker["uploaded_at"] = _now()
    return marker


def _as_stream(marker: dict) -> BinaryIO:
    """One line of JSON: read_files reads JSON Lines by default."""
    return BytesIO((json.dumps(marker, separators=(",", ":")) + "\n").encode("utf-8"))


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")
