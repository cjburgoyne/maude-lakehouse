"""Tests for maude_lakehouse.config: the project layout every module relies on (ADR 0001)."""

from pathlib import Path

from maude_lakehouse import config


def test_layout_under_the_project_root():
    root = Path("project")
    assert config.manifest_path(root) == root / "metadata" / "ingestion.db"
    assert config.downloads_dir(root) == root / "data" / "downloads"
    assert config.raw_dir(root, "device") == root / "data" / "raw" / "device"
    assert config.bronze_dataset_dir(root, "device") == root / "data" / "bronze" / "device"
    assert config.bronze_dir(root, "device", 30) == root / "data" / "bronze" / "device" / "version_id=30"
