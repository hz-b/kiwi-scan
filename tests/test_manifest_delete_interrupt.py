# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin fuer Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Ctrl+C during ``manifestfiles --delete`` / ManifestArchiveDeleter.archive_and_delete."""

import io
import tarfile
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

import yaml

from kiwi_scan.cli import manifestfiles
from kiwi_scan.data.manifestwriter import (
    ManifestArchiveDeleter,
    ManifestDeleteInterrupted,
    ManifestResolver,
)


def _interrupt_on_call(original, call_number):
    """Wrap ``original`` so that its ``call_number``-th call raises KeyboardInterrupt."""
    calls = []

    def wrapper(*args, **kwargs):
        calls.append(None)
        if len(calls) == call_number:
            raise KeyboardInterrupt
        return original(*args, **kwargs)

    return wrapper


class ManifestDeleteTestCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.data_dir = Path(tmp.name).resolve()
        self.bundle_dir = self.data_dir / "bundles"
        self.data_files = []
        for index in range(3):
            path = self.data_dir / f"scan{index}.txt"
            path.write_text(f"{index}\n" * 100, encoding="utf-8")
            self.data_files.append(path)
        self.manifest = self.data_dir / "manifest.yaml"
        self.manifest.write_text(
            yaml.safe_dump(
                {
                    "manifest": {"created_at": "2026-05-01T10:00:00+02:00"},
                    "scans": [
                        {"id": f"scan_{i}", "created_at": f"2026-05-01T10:0{i}:00+02:00", "data_file": p.name}
                        for i, p in enumerate(self.data_files)
                    ],
                }
            ),
            encoding="utf-8",
        )
        self.all_files = [self.manifest, *self.data_files]
        # Delete order: data files in plan order (newest scan first), manifest last.
        self.data_delete_order = list(reversed(self.data_files))

    def make_plan(self):
        resolver = ManifestResolver(str(self.data_dir))
        return resolver.plan_delete_bundle([self.manifest], bundle_dir=self.bundle_dir)

    def bundles(self):
        return sorted(self.bundle_dir.glob("*")) if self.bundle_dir.exists() else []


class TestArchiveDeleterInterrupt(ManifestDeleteTestCase):
    def test_ctrl_c_while_writing_bundle_removes_it_and_deletes_nothing(self):
        plan = self.make_plan()
        for call_number in (1, 2, len(self.all_files)):
            with self.subTest(interrupted_add=call_number):
                wrapper = _interrupt_on_call(tarfile.TarFile.addfile, call_number)
                with patch.object(tarfile.TarFile, "addfile", wrapper), \
                        self.assertLogs("kiwi_scan.data.manifestwriter", "WARNING"), \
                        self.assertRaises(KeyboardInterrupt) as ctx:
                    ManifestArchiveDeleter.archive_and_delete(plan)

                self.assertNotIsInstance(ctx.exception, ManifestDeleteInterrupted)
                self.assertFalse(plan.bundle_file.exists())
                self.assertEqual(self.bundles(), [])
                for path in self.all_files:
                    self.assertTrue(path.exists(), path)

    def test_ctrl_c_while_verifying_bundle_removes_it(self):
        plan = self.make_plan()
        with patch.object(ManifestArchiveDeleter, "_verify_bundle", side_effect=KeyboardInterrupt), \
                self.assertLogs("kiwi_scan.data.manifestwriter", "WARNING"), \
                self.assertRaises(KeyboardInterrupt):
            ManifestArchiveDeleter.archive_and_delete(plan)

        self.assertEqual(self.bundles(), [])
        for path in self.all_files:
            self.assertTrue(path.exists(), path)

    def test_ctrl_c_while_deleting_reports_partial_result(self):
        plan = self.make_plan()
        wrapper = _interrupt_on_call(Path.unlink, 2)
        with patch.object(Path, "unlink", wrapper), \
                self.assertLogs("kiwi_scan.data.manifestwriter", "WARNING"), \
                self.assertRaises(ManifestDeleteInterrupted) as ctx:
            ManifestArchiveDeleter.archive_and_delete(plan)

        result = ctx.exception.result
        self.assertIsInstance(ctx.exception, KeyboardInterrupt)
        self.assertTrue(result.interrupted)
        first, *rest = self.data_delete_order
        self.assertEqual(result.deleted_files, [first])
        self.assertEqual(result.failed_files, [*rest, self.manifest])
        self.assertEqual(set(result.archived_files), set(self.all_files))
        # Manifest is deleted last, so it still indexes the files left on disk.
        self.assertTrue(self.manifest.exists())
        self.assertFalse(first.exists())

        with tarfile.open(result.bundle_file, "r:gz") as tar:
            names = tar.getnames()
            restore_map = yaml.safe_load(tar.extractfile("restore_map.yaml"))
        self.assertIn("restore_map.yaml", names)
        self.assertEqual(
            {entry["original_path"] for entry in restore_map["files"]},
            {str(path) for path in self.all_files},
        )

    def test_ctrl_c_right_after_unlink_counts_file_as_deleted(self):
        plan = self.make_plan()
        original_unlink = Path.unlink

        def unlink_then_interrupt(path, *args, **kwargs):
            original_unlink(path, *args, **kwargs)
            raise KeyboardInterrupt

        with patch.object(Path, "unlink", unlink_then_interrupt), \
                self.assertLogs("kiwi_scan.data.manifestwriter", "WARNING"), \
                self.assertRaises(ManifestDeleteInterrupted) as ctx:
            ManifestArchiveDeleter.archive_and_delete(plan)

        first = self.data_delete_order[0]
        self.assertEqual(ctx.exception.result.deleted_files, [first])
        self.assertNotIn(first, ctx.exception.result.failed_files)

    def test_manifest_is_deleted_after_data_files(self):
        plan = self.make_plan()
        order = []
        original_unlink = Path.unlink

        def recording_unlink(path, *args, **kwargs):
            order.append(path)
            return original_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", recording_unlink):
            result = ManifestArchiveDeleter.archive_and_delete(plan)

        self.assertEqual(order, [*self.data_delete_order, self.manifest])
        self.assertFalse(result.interrupted)

    def test_bundle_that_fails_verification_is_removed_and_nothing_deleted(self):
        plan = self.make_plan()

        def truncated(cls, bundle, restore_map):
            restore_map["files"][0]["size"] += 1
            return original_verify(bundle, restore_map)

        original_verify = ManifestArchiveDeleter._verify_bundle
        with patch.object(ManifestArchiveDeleter, "_verify_bundle", classmethod(truncated)), \
                self.assertLogs("kiwi_scan.data.manifestwriter", "WARNING"), \
                self.assertRaisesRegex(OSError, "does not match"):
            ManifestArchiveDeleter.archive_and_delete(plan)

        self.assertEqual(self.bundles(), [])
        for path in self.all_files:
            self.assertTrue(path.exists(), path)


class TestManifestfilesCliInterrupt(ManifestDeleteTestCase):
    def run_cli(self):
        stdout, stderr = io.StringIO(), io.StringIO()
        argv = ["--delete", "--yes", "--manifest-file", str(self.manifest), "--bundle-dir", str(self.bundle_dir)]
        with redirect_stdout(stdout), redirect_stderr(stderr):
            rc = manifestfiles.main(argv)
        return rc, stdout.getvalue(), stderr.getvalue()

    def test_ctrl_c_while_writing_bundle(self):
        wrapper = _interrupt_on_call(tarfile.TarFile.addfile, 2)
        with patch.object(tarfile.TarFile, "addfile", wrapper), \
                self.assertLogs("kiwi_scan.data.manifestwriter", "WARNING"):
            rc, _, err = self.run_cli()

        self.assertEqual(rc, 130)
        self.assertIn("No original file was deleted", err)
        self.assertIn("incomplete bundle", err)
        self.assertNotIn("Traceback", err)
        self.assertEqual(self.bundles(), [])
        for path in self.all_files:
            self.assertTrue(path.exists(), path)

    def test_ctrl_c_while_deleting_lists_remaining_files(self):
        wrapper = _interrupt_on_call(Path.unlink, 3)
        with patch.object(Path, "unlink", wrapper), \
                self.assertLogs("kiwi_scan.data.manifestwriter", "WARNING"):
            rc, _, err = self.run_cli()

        self.assertEqual(rc, 130)
        bundles = self.bundles()
        self.assertEqual(len(bundles), 1)
        self.assertIn("Deleted 2 of 4 archived files", err)
        self.assertIn(str(bundles[0]), err)
        remaining = err.split("Still on disk:\n", 1)[1].splitlines()
        self.assertEqual(remaining, [str(self.data_delete_order[2]), str(self.manifest)])

    def test_ctrl_c_after_delete_finished(self):
        original_print = print
        calls = []

        def interrupt_on_summary(*args, **kwargs):
            if args and str(args[0]).startswith("Created bundle:"):
                calls.append(args)
                raise KeyboardInterrupt
            return original_print(*args, **kwargs)

        with patch("builtins.print", interrupt_on_summary):
            rc, _, err = self.run_cli()

        self.assertEqual(rc, 130)
        self.assertEqual(len(calls), 1)
        self.assertIn("Archive and delete had finished", err)
        for path in self.all_files:
            self.assertFalse(path.exists(), path)


if __name__ == "__main__":
    unittest.main(verbosity=2)
