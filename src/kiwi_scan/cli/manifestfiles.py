# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin für Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

from __future__ import annotations

import argparse
import os
import sys
from typing import Optional

from kiwi_scan.data.manifestwriter import (
    ManifestArchiveDeleter,
    ManifestDeleteInterrupted,
    ManifestResolver,
    ManifestWriter,
)
from kiwi_scan.scan.tools import set_valid_logging_level


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="manifestfiles",
        description=(
            "List manifest-related files, create manifests, or archive and delete files.\n\n"
            "By default, all manifest*.yaml files in KIWI_SCAN_DATA_DIR are scanned, "
            "and only scan data files are printed.\n\n"
            "Examples:\n"
            "  manifestfiles --new-manifest\n"
            "  manifestfiles --new-manifest experiment.yaml\n"
            "  manifestfiles --create scan1.txt scan2.txt\n"
            "  manifestfiles --create scan1.txt --manifest-file manifest_for_spec.yaml\n"
            "  manifestfiles --delete --manifest-file manifest.yaml --include-meta --dry-run\n"
            "  manifestfiles --delete --manifest-file manifest.yaml --include-meta"
        ),
        formatter_class=argparse.RawTextHelpFormatter,
    )
    parser.add_argument(
        "--data-dir",
        help="Directory containing manifest*.yaml/yml files. Defaults to KIWI_SCAN_DATA_DIR.",
    )
    parser.add_argument(
        "--manifest-file",
        action="append",
        default=[],
        help=(
            "Explicit manifest file to inspect. Repeatable. Overrides manifest discovery. "
            "With --create, this is the output manifest path and may be used only once."
        ),
    )
    action_group = parser.add_mutually_exclusive_group()
    action_group.add_argument(
        "--new-manifest",
        "--newmanifest",
        dest="new_manifest",
        nargs="?",
        const=True,
        default=None,
        metavar="FILE",
        help=(
            "Create and activate a new manifest, optionally with an explicit filename, "
            "then print its path. Use --data-dir to choose its directory."
        ),
    )
    action_group.add_argument(
        "--last-scan",
        action="store_true",
        help=(
            "Print only files of scan index 0 (newest) from manifest index 0, "
            "or from one explicit --manifest-file."
        ),
    )
    action_group.add_argument(
        "--create",
        nargs="+",
        metavar="DATA_FILE",
        help=(
            "Create a new small manifest that references the given data files, "
            "then print the created manifest path."
        ),
    )
    action_group.add_argument(
        "--delete",
        action="store_true",
        help=(
            "Interactively archive manifest-related files into a bundle and then delete them. "
            "Use --dry-run to only print the deletion plan."
        ),
    )
    parser.add_argument(
        "--include-meta",
        action="store_true",
        help="Also print metadata files referenced by scan entries.",
    )
    parser.add_argument(
        "--include-manifest",
        action="store_true",
        help="Also print the manifest file path itself.",
    )
    parser.add_argument(
        "--missing",
        action="store_true",
        help="Also print referenced files that do not exist on disk.",
    )
    parser.add_argument(
        "--bundle-dir",
        default="/tmp",
        help="Directory for --delete archive bundles. Default: /tmp",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="With --delete, print the plan without creating an archive or deleting files.",
    )
    parser.add_argument(
        "--yes",
        "-y",
        action="store_true",
        help="With --delete, do not ask for interactive confirmation.",
    )
    parser.add_argument(
        "--log-level",
        type=int,
        default=3,   # WARNING
        help="MBBO record level (0..5) mapped to Python logging",
    )
    
    args = parser.parse_args(argv)

    if args.last_scan and len(args.manifest_file) > 1:
        parser.error("--last-scan accepts at most one --manifest-file")

    if args.new_manifest is not None and args.manifest_file:
        parser.error("--new-manifest does not accept --manifest-file; use --new-manifest FILE")
    
    if args.log_level is not None:
        set_valid_logging_level(args.log_level)

    # Delete phase for the Ctrl+C message: None, "archiving" (no original deleted yet) or "done".
    delete_phase = None
    try:
        if args.new_manifest is not None:
            filename = None if args.new_manifest is True else args.new_manifest
            directory = args.data_dir
            if filename is None and directory is None:
                directory = os.environ.get("KIWI_SCAN_DATA_DIR")
            manifest_path = ManifestWriter.newmanifest(filename, directory=directory)
            print(manifest_path)
            return 0

        if args.create:
            if len(args.manifest_file) > 1:
                parser.error("--create accepts at most one --manifest-file output path")

            manifest_path = ManifestWriter.create_small_manifest(
                args.create,
                filename=args.manifest_file[0] if args.manifest_file else None,
                directory=args.data_dir,
            )
            print(manifest_path)
            return 0

        if args.data_dir or not args.manifest_file:
            resolver = ManifestResolver(args.data_dir)
        else:
            resolver = ManifestResolver.from_manifest_file(args.manifest_file[0])

        manifests = resolver.resolve_manifests(args.manifest_file)
        if not manifests:
            parser.exit(1, f"No manifest*.yaml or manifest*.yml files found in {resolver.data_dir}\n")

        if args.delete:
            plan = resolver.plan_delete_bundle(
                manifests,
                include_meta=args.include_meta,
                include_manifest=True,
                bundle_dir=args.bundle_dir,
            )

            print(f"Bundle: {plan.bundle_file}")
            print("Files to archive and delete:")
            for path in plan.files_to_delete:
                print(path)

            if plan.missing_files:
                print("Missing references:")
                for path in plan.missing_files:
                    print(path)

            if plan.skipped_files:
                print("Skipped non-regular files:")
                for path in plan.skipped_files:
                    print(path)

            if args.dry_run:
                ManifestArchiveDeleter.archive_and_delete(plan, dry_run=True)
                return 0

            if not args.yes:
                answer = input("Archive these files and delete originals? [y/N] ").strip().lower()
                if answer not in {"y", "yes"}:
                    parser.exit(1, "Aborted. No files were deleted.\n")

            delete_phase = "archiving"
            result = ManifestArchiveDeleter.archive_and_delete(plan)
            delete_phase = "done"
            print(f"Created bundle: {result.bundle_file}")
            print(f"Deleted files: {len(result.deleted_files)}")
            if result.failed_files:
                print(f"Failed files: {len(result.failed_files)}")
                return 1
            return 0

        if args.last_scan:
            ref = resolver.select_scan_ref(str(manifests[0]), scan_index=0)
            candidates = [ref.data_file]
            if args.include_meta:
                candidates.append(ref.metadata_file)
            if args.include_manifest:
                candidates.insert(0, ref.manifest_file)
            files = iter(dict.fromkeys(
                path.expanduser().resolve(strict=False)
                for path in candidates
                if path is not None and (args.missing or path.exists())
            ))
        else:
            files = resolver.iterate_files(
                manifests,
                include_meta=args.include_meta,
                include_manifest=args.include_manifest,
                missing=args.missing,
            )

        count = 0
        for path in files:
            print(path)
            count += 1

        if count == 0:
            parser.exit(1, "No matching file references found. Use --include-meta or --missing if needed.\n")
        return 0
    except (FileNotFoundError, OSError, ValueError, IndexError) as exc:
        parser.exit(2, f"manifestfiles: error: {exc}\n")
    except ManifestDeleteInterrupted as exc:
        sys.stderr.write(_delete_interrupted_message(exc.result))
        return 130
    except KeyboardInterrupt:
        message = "\nmanifestfiles: interrupted by ctrl + c\n"
        if delete_phase == "archiving":
            message += (
                "No original file was deleted. "
                f"The incomplete bundle {plan.bundle_file} was removed.\n"
            )
        elif delete_phase == "done":
            message += f"Archive and delete had finished. Bundle: {plan.bundle_file}\n"
        sys.stderr.write(message)
        return 130


def _delete_interrupted_message(result) -> str:
    """Describe what an interrupted delete step left behind."""
    archived = set(result.archived_files)
    remaining = [path for path in result.failed_files if path in archived]
    lines = [
        "",
        "manifestfiles: interrupted by ctrl + c while deleting originals",
        f"Deleted {len(result.deleted_files)} of {len(result.archived_files)} archived files.",
        f"All of them are in {result.bundle_file}",
    ]
    if remaining:
        lines.append("Still on disk:")
        lines.extend(str(path) for path in remaining)
    return "\n".join(lines) + "\n"

if __name__ == "__main__":
    raise SystemExit(main())
