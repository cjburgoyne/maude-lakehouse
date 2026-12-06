"""Command-line entry point. Keep this thin: parse arguments, call library code, print results."""

import argparse
import json
import sys
from pathlib import Path
from zipfile import BadZipFile

import httpx

from maude_lakehouse import families
from maude_lakehouse.bronze import upload
from maude_lakehouse.bronze.parse import parse_versions
from maude_lakehouse.ingestion.download import check_file, download_file, make_client
from maude_lakehouse.ingestion.landing import land_file
from maude_lakehouse.profiling.source_profile import profile_zip, write_reports


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="maude-lakehouse")
    commands = parser.add_subparsers(dest="command", required=True)

    land = commands.add_parser("land", help="Validate a source zip and land it in the raw zone")
    land.add_argument("source", type=Path, help="Path to the downloaded zip file")
    land.add_argument("--dataset", required=True, help="Dataset name, e.g. device, foitext, mdrfoi")
    land.add_argument("--source-url", help="URL from which the file was downloaded")
    land.add_argument("--project-root", type=Path, default=Path.cwd(), help="Project root (default: current folder)")

    profile = commands.add_parser("profile", help="Profile source zips: encoding, line breaks, field counts, columns")
    profile.add_argument("sources", nargs="+", type=Path, help="Zip files to profile (same file family)")
    profile.add_argument(
        "--out-dir",
        type=Path,
        default=Path("metadata/profiles"),
        help="Where to write the reports (default: metadata/profiles, which git ignores)",
    )
    profile.add_argument("--max-records", type=int, help="Stop after this many records per file")
    profile.add_argument(
        "--samples",
        action="store_true",
        help="Include sample values and raw lines. They can contain names and narrative text; do not commit.",
    )

    download = commands.add_parser(
        "download", help="Download FDA files and land them, skipping files the server reports unchanged"
    )
    download.add_argument("filenames", nargs="*", help="FDA file names, e.g. deviceadd.zip mdrfoiadd.zip")
    download.add_argument(
        "--set",
        dest="file_set",
        choices=sorted(families.FILE_SETS),
        help="A named set of files, e.g. monthly (current, Add, and Change for mdrfoi, device, foitext)",
    )
    download.add_argument("--dataset", help="Dataset name for all files (default: inferred from each file name)")
    download.add_argument("--force", action="store_true", help="Download even if the server reports no change")
    download.add_argument(
        "--check-only", action="store_true", help="Only report new / changed / unchanged; download nothing"
    )
    download.add_argument(
        "--project-root", type=Path, default=Path.cwd(), help="Project root (default: current folder)"
    )

    parse = commands.add_parser(
        "parse", help="Parse landed versions into bronze Parquet with quarantine and lineage (ADR 0003)"
    )
    parse.add_argument("version_ids", nargs="*", type=int, help="Source version ids from the manifest")
    parse.add_argument(
        "--pending", action="store_true", help="Parse every version not yet parsed successfully (new or failed)"
    )
    parse.add_argument("--dataset", help="Only versions of this dataset, e.g. device")
    parse.add_argument("--project-root", type=Path, default=Path.cwd(), help="Project root (default: current folder)")

    up = commands.add_parser(
        "upload", help="Upload parsed bronze versions to the Databricks volume (ADR 0006; needs the databricks extra)"
    )
    up.add_argument("version_ids", nargs="*", type=int, help="Source version ids from the manifest")
    up.add_argument(
        "--pending",
        action="store_true",
        help="Upload every parsed version not yet uploaded, or re-parsed since its last upload",
    )
    up.add_argument("--dataset", help="Only versions of this dataset, e.g. device")
    up.add_argument("--dry-run", action="store_true", help="List what would be uploaded; upload nothing")
    up.add_argument(
        "--profile",
        default=upload.DEFAULT_PROFILE,
        help=f"Profile in ~/.databrickscfg (default: {upload.DEFAULT_PROFILE})",
    )
    up.add_argument("--volume", default=upload.DEFAULT_VOLUME, help=f"Target volume (default: {upload.DEFAULT_VOLUME})")
    up.add_argument("--project-root", type=Path, default=Path.cwd(), help="Project root (default: current folder)")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    commands = {
        "land": run_land,
        "profile": run_profile,
        "download": run_downloads,
        "parse": run_parse,
        "upload": run_upload,
    }
    return commands[args.command](args)


def run_land(args: argparse.Namespace) -> int:
    try:
        result = land_file(args.source, args.dataset, args.project_root, args.source_url)
    except (OSError, ValueError, BadZipFile) as error:  # FileNotFoundError is an OSError
        print(f"land failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0


def run_profile(args: argparse.Namespace) -> int:
    try:
        profiles = [
            profile_zip(source, max_records=args.max_records, include_samples=args.samples, progress=True)
            for source in args.sources
        ]
        paths = write_reports(profiles, args.out_dir)
    except (OSError, ValueError, BadZipFile) as error:
        print(f"profile failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(paths, indent=2))
    return 0


def run_downloads(args: argparse.Namespace) -> int:
    """Process each file in turn. One failure doesn't stop the rest, but makes the exit code 1."""
    filenames = list(args.filenames) + (families.file_set(args.file_set) if args.file_set else [])
    filenames = list(dict.fromkeys(filenames))  # a file named twice is processed once, in first-seen order
    if not filenames:
        print("Give FDA file names to download, or --set (for example --set monthly).", file=sys.stderr)
        return 2

    results = []
    with make_client() as client:
        for filename in args.filenames:
            try:
                if args.check_only:
                    result = check_file(filename, args.project_root, client=client)
                else:
                    result = download_file(
                        filename,
                        args.project_root,
                        client=client,
                        dataset=args.dataset,
                        force=args.force,
                        progress=True,
                    )
            except (httpx.HTTPError, ValueError, BadZipFile) as error:
                result = {"filename": filename, "status": "error", "error": str(error)}
            results.append(result)

    print(json.dumps(results, indent=2))
    return 1 if any(r["status"] == "error" for r in results) else 0


def run_parse(args: argparse.Namespace) -> int:
    """Parse the selected versions. Exit code 1 if any version failed or nothing was selected."""
    if not args.version_ids and not args.pending:
        print("Give version ids to parse, or --pending for every version not yet parsed successfully.", file=sys.stderr)
        return 2

    try:
        results = parse_versions(
            args.project_root,
            version_ids=args.version_ids,
            dataset_name=args.dataset,
            pending_only=args.pending,
            progress=True,
        )
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 2

    print(json.dumps(results, indent=2))
    return 1 if any(r["status"] == "failed" for r in results) else 0


def run_upload(args: argparse.Namespace, client: upload.VolumeClient | None = None) -> int:
    """Upload the selected versions. Exit code 1 if any version failed or was skipped, 2 for a usage problem."""
    if not args.version_ids and not args.pending:
        print("Give version ids to upload, or --pending for every version not yet uploaded.", file=sys.stderr)
        return 2

    selection = {"version_ids": args.version_ids, "dataset_name": args.dataset, "pending_only": args.pending}
    if args.dry_run:
        rows, not_parsed = upload.select_versions(args.project_root, **selection)
        plan = [
            {
                "version_id": row["version_id"],
                "dataset": row["dataset_name"],
                "source_filename": row["source_filename"],
                "target": f"{args.volume.rstrip('/')}/{row['dataset_name']}/version_id={row['version_id']}",
            }
            for row in rows
        ]
        plan += [{"version_id": v, "status": "skipped", "error": "not parsed successfully"} for v in not_parsed]
        print(json.dumps(plan, indent=2))
        return 0

    try:
        client = client or upload.make_volume_client(args.profile)
    except (RuntimeError, ValueError) as error:  # missing SDK, or a profile the SDK can't use
        print(str(error), file=sys.stderr)
        return 2

    results = upload.upload_versions(args.project_root, client, volume=args.volume, progress=True, **selection)
    print(json.dumps(results, indent=2))
    return 1 if any(r["status"] != "uploaded" for r in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
