"""Where the pipeline keeps its files, relative to the project root (ADR 0001).

Git ignores data/ and metadata/. Every module builds these paths through the functions here, so the layout is
defined in one place.
"""

from pathlib import Path


def manifest_path(project_root: Path) -> Path:
    """The SQLite manifest (ADR 0002)."""
    return project_root / "metadata" / "ingestion.db"


def downloads_dir(project_root: Path) -> Path:
    """Scratch space for files being downloaded, before they are landed."""
    return project_root / "data" / "downloads"


def raw_dir(project_root: Path, dataset: str) -> Path:
    """Landed source zips for one dataset, stored by SHA-256."""
    return project_root / "data" / "raw" / dataset


def bronze_dataset_dir(project_root: Path, dataset: str) -> Path:
    """Bronze output for every version of one dadtaset."""
    return project_root / "data" / "bronze" / dataset


def bronze_dir(project_root: Path, dataset: str, version_id: int) -> Path:
    """Bronze output for one version: data.parquet and quarantine.parquet (ADR 0003)."""
    return bronze_dataset_dir(project_root, dataset) / f"version_id={version_id}"
