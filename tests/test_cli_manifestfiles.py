# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin fuer Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Unit tests for the manifestfiles CLI (specs MF-xx).

ManifestWriter, ManifestResolver and ManifestArchiveDeleter are mocked, so
no manifest, state file or archive is created and no file is deleted.
"""

import io
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from kiwi_scan.cli import manifestfiles as cli


class ManifestFilesTestCase(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.dict(os.environ, {"KIWI_SCAN_DATA_DIR": str(self.tmp)}))
        self.set_level = stack.enter_context(patch.object(cli, "set_valid_logging_level"))
        self.writer = stack.enter_context(patch.object(cli, "ManifestWriter"))
        self.deleter = stack.enter_context(patch.object(cli, "ManifestArchiveDeleter"))
        self.resolver = Mock()
        self.resolver.data_dir = self.tmp
        self.manifest = self.tmp / "manifest_1.yaml"
        self.resolver.resolve_manifests.return_value = [self.manifest]
        self.resolver_cls = stack.enter_context(patch.object(cli, "ManifestResolver"))
        self.resolver_cls.return_value = self.resolver
        self.resolver_cls.from_manifest_file.return_value = self.resolver
        self.input = stack.enter_context(patch("builtins.input"))
        self.stdout = stack.enter_context(redirect_stdout(io.StringIO()))
        self.stderr = stack.enter_context(redirect_stderr(io.StringIO()))

    def run_cli(self, *arguments):
        return cli.main(list(arguments))

    def assert_exit(self, code, *arguments):
        with self.assertRaises(SystemExit) as ctx:
            self.run_cli(*arguments)
        self.assertEqual(ctx.exception.code, code)

    def lines(self):
        return self.stdout.getvalue().splitlines()


class TestArguments(ManifestFilesTestCase):
    def test_mf17_actions_are_mutually_exclusive(self):
        self.assert_exit(2, "--last-scan", "--delete")
        self.assert_exit(2, "--new-manifest", "--create", "a.txt")

    def test_mf03_new_manifest_rejects_manifest_file(self):
        self.assert_exit(2, "--new-manifest", "--manifest-file", "m.yaml")
        self.writer.newmanifest.assert_not_called()

    def test_mf05_create_accepts_one_output_manifest(self):
        self.assert_exit(2, "--create", "a.txt", "--manifest-file", "a.yaml", "--manifest-file", "b.yaml")
        self.writer.create_small_manifest.assert_not_called()

    def test_mf10_last_scan_accepts_one_manifest_file(self):
        self.assert_exit(2, "--last-scan", "--manifest-file", "a.yaml", "--manifest-file", "b.yaml")

    def test_mf18_default_log_level_is_warning(self):
        self.resolver.iterate_files.return_value = [self.tmp / "a.txt"]
        self.run_cli()
        self.set_level.assert_called_once_with(3)


class TestCreate(ManifestFilesTestCase):
    def test_mf01_new_manifest_defaults_to_data_dir_env(self):
        self.writer.newmanifest.return_value = "/data/manifest_new.yaml"
        self.assertEqual(self.run_cli("--new-manifest"), 0)
        self.writer.newmanifest.assert_called_once_with(None, directory=str(self.tmp))
        self.assertEqual(self.lines(), ["/data/manifest_new.yaml"])

    def test_mf01_newmanifest_alias_and_data_dir(self):
        self.run_cli("--newmanifest", "--data-dir", "/other")
        self.writer.newmanifest.assert_called_once_with(None, directory="/other")

    def test_mf02_new_manifest_with_filename_does_not_use_env_dir(self):
        self.run_cli("--new-manifest", "exp.yaml")
        self.writer.newmanifest.assert_called_once_with("exp.yaml", directory=None)

    def test_mf04_create_small_manifest(self):
        self.writer.create_small_manifest.return_value = "/data/m.yaml"
        self.assertEqual(self.run_cli("--create", "a.txt", "b.txt", "--manifest-file", "m.yaml",
                                      "--data-dir", "/data"), 0)
        self.writer.create_small_manifest.assert_called_once_with(
            ["a.txt", "b.txt"], filename="m.yaml", directory="/data")
        self.assertEqual(self.lines(), ["/data/m.yaml"])

    def test_mf04_create_without_manifest_file(self):
        self.run_cli("--create", "a.txt")
        self.writer.create_small_manifest.assert_called_once_with(["a.txt"], filename=None, directory=None)


class TestListing(ManifestFilesTestCase):
    def test_mf06_default_listing_prints_each_file(self):
        files = [self.tmp / "a.txt", self.tmp / "b.txt"]
        self.resolver.iterate_files.return_value = iter(files)
        self.assertEqual(self.run_cli(), 0)
        self.resolver_cls.assert_called_once_with(None)
        self.resolver.resolve_manifests.assert_called_once_with([])
        self.resolver.iterate_files.assert_called_once_with(
            [self.manifest], include_meta=False, include_manifest=False, missing=False)
        self.assertEqual(self.lines(), [str(p) for p in files])

    def test_mf06_listing_flags_are_forwarded(self):
        self.resolver.iterate_files.return_value = [self.tmp / "a.txt"]
        self.run_cli("--data-dir", "/data", "--include-meta", "--include-manifest", "--missing")
        self.resolver_cls.assert_called_once_with("/data")
        self.resolver.iterate_files.assert_called_once_with(
            [self.manifest], include_meta=True, include_manifest=True, missing=True)

    def test_mf07_explicit_manifest_file_uses_its_directory(self):
        self.resolver.iterate_files.return_value = [self.tmp / "a.txt"]
        self.run_cli("--manifest-file", "m.yaml")
        self.resolver_cls.from_manifest_file.assert_called_once_with("m.yaml")
        self.resolver.resolve_manifests.assert_called_once_with(["m.yaml"])

    def test_mf08_no_manifests_exit_1(self):
        self.resolver.resolve_manifests.return_value = []
        self.assert_exit(1)
        self.assertIn("No manifest*.yaml or manifest*.yml files found", self.stderr.getvalue())

    def test_mf09_no_files_exit_1(self):
        self.resolver.iterate_files.return_value = iter([])
        self.assert_exit(1)
        self.assertIn("No matching file references found", self.stderr.getvalue())

    def test_mf11_last_scan_prints_existing_files_of_newest_scan(self):
        data = self.tmp / "scan.txt"
        meta = self.tmp / "scan.meta"
        data.write_text("x")
        self.resolver.select_scan_ref.return_value = SimpleNamespace(
            data_file=data, metadata_file=meta, manifest_file=self.manifest)
        self.assertEqual(self.run_cli("--last-scan", "--include-meta"), 0)
        self.resolver.select_scan_ref.assert_called_once_with(str(self.manifest), scan_index=0)
        self.assertEqual(self.lines(), [str(data.resolve())])

    def test_mf11_last_scan_with_manifest_and_missing(self):
        data = self.tmp / "scan.txt"
        meta = self.tmp / "scan.meta"
        self.resolver.select_scan_ref.return_value = SimpleNamespace(
            data_file=data, metadata_file=meta, manifest_file=self.manifest)
        self.run_cli("--last-scan", "--include-meta", "--include-manifest", "--missing")
        self.assertEqual(self.lines(), [str(p.resolve()) for p in (self.manifest, data, meta)])

    def test_mf15_resolver_errors_exit_2(self):
        for exc in (FileNotFoundError("gone"), ValueError("bad"), IndexError("idx"), OSError("io")):
            with self.subTest(exc=type(exc).__name__):
                self.stderr.seek(0)
                self.stderr.truncate()
                self.resolver.resolve_manifests.side_effect = exc
                self.assert_exit(2)
                self.assertTrue(self.stderr.getvalue().startswith("manifestfiles: error: "))

    def test_mf16_ctrl_c_returns_130(self):
        self.resolver.resolve_manifests.side_effect = KeyboardInterrupt
        self.assertEqual(self.run_cli(), 130)
        self.assertIn("interrupted by ctrl + c", self.stderr.getvalue())
        self.assertNotIn("bundle", self.stderr.getvalue())


class TestDelete(ManifestFilesTestCase):
    def setUp(self):
        super().setUp()
        self.plan = SimpleNamespace(
            bundle_file=Path("/tmp/bundle.tar.gz"),
            files_to_delete=[self.tmp / "a.txt"],
            missing_files=[self.tmp / "gone.txt"],
            skipped_files=[],
        )
        self.resolver.plan_delete_bundle.return_value = self.plan
        self.deleter.archive_and_delete.return_value = SimpleNamespace(
            bundle_file=self.plan.bundle_file, deleted_files=[self.tmp / "a.txt"], failed_files=[])

    def test_mf12_dry_run_prints_plan_without_prompt(self):
        self.assertEqual(self.run_cli("--delete", "--dry-run", "--bundle-dir", "/b"), 0)
        self.resolver.plan_delete_bundle.assert_called_once_with(
            [self.manifest], include_meta=False, include_manifest=True, bundle_dir="/b")
        self.deleter.archive_and_delete.assert_called_once_with(self.plan, dry_run=True)
        self.input.assert_not_called()
        out = self.stdout.getvalue()
        self.assertIn("Bundle: /tmp/bundle.tar.gz", out)
        self.assertIn("Missing references:", out)
        self.assertNotIn("Skipped non-regular files:", out)

    def test_mf13_prompt_declined_deletes_nothing(self):
        for answer in ("", "n", "no", "maybe"):
            with self.subTest(answer=answer):
                self.input.return_value = answer
                self.assert_exit(1, "--delete")
                self.deleter.archive_and_delete.assert_not_called()

    def test_mf13_prompt_accepted_deletes(self):
        for answer in ("y", " YES "):
            with self.subTest(answer=answer):
                self.deleter.archive_and_delete.reset_mock()
                self.input.return_value = answer
                self.assertEqual(self.run_cli("--delete"), 0)
                self.deleter.archive_and_delete.assert_called_once_with(self.plan)

    def test_mf14_yes_skips_prompt_and_reports_counts(self):
        self.assertEqual(self.run_cli("--delete", "-y", "--include-meta"), 0)
        self.input.assert_not_called()
        self.assertTrue(self.resolver.plan_delete_bundle.call_args.kwargs["include_meta"])
        self.assertIn("Created bundle: /tmp/bundle.tar.gz", self.stdout.getvalue())
        self.assertIn("Deleted files: 1", self.stdout.getvalue())

    def test_mf14_failed_deletions_return_1(self):
        self.deleter.archive_and_delete.return_value.failed_files = [self.tmp / "a.txt"]
        self.assertEqual(self.run_cli("--delete", "--yes"), 1)
        self.assertIn("Failed files: 1", self.stdout.getvalue())

    def test_mf16_ctrl_c_during_delete_names_bundle(self):
        self.deleter.archive_and_delete.side_effect = KeyboardInterrupt
        self.assertEqual(self.run_cli("--delete", "--yes"), 130)
        self.assertIn("/tmp/bundle.tar.gz", self.stderr.getvalue())


if __name__ == "__main__":
    unittest.main(verbosity=2)
