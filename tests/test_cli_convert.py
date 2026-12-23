# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin fuer Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Unit tests for the kiwi-convert and kiwi2spec CLIs (specs CONV-xx, K2S-xx).

Loaders and writers are mocked, so no data files are read or written.
"""

import io
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from kiwi_scan.cli import convert as cli
from kiwi_scan.cli import kiwi2spec


class ConvertTestCase(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.bundle = object()
        self.from_manifest = stack.enter_context(
            patch.object(cli, "load_export_bundle_from_manifest", return_value=self.bundle))
        self.from_file = stack.enter_context(
            patch.object(cli, "load_export_bundle_from_scan_file", return_value=self.bundle))
        self.from_latest = stack.enter_context(
            patch.object(cli, "load_export_bundle_from_latest_manifest", return_value=self.bundle))
        self.writer = Mock()
        self.get_writer = stack.enter_context(patch.object(cli, "get_writer", return_value=self.writer))
        self.set_level = stack.enter_context(patch.object(cli, "set_valid_logging_level"))
        self.stderr = stack.enter_context(redirect_stderr(io.StringIO()))
        self.stdout = stack.enter_context(redirect_stdout(io.StringIO()))

    def run_cli(self, *arguments):
        return cli.main(list(arguments))

    def assert_exit(self, code, *arguments):
        with self.assertRaises(SystemExit) as ctx:
            self.run_cli(*arguments)
        self.assertEqual(ctx.exception.code, code)


class TestConvertArguments(ConvertTestCase):
    def test_conv01_exactly_one_source_is_required(self):
        out = ["--format", "spec", "--out", "x.spec"]
        for sources in ([], ["--manifest-file", "m.yaml", "--data-file", "d.txt"],
                        ["--data-file", "d.txt", "--latest-manifest"]):
            with self.subTest(sources=sources):
                self.assert_exit(2, *(sources + out))
        self.get_writer.assert_not_called()

    def test_conv02_format_and_out_are_required_and_format_is_checked(self):
        src = ["--data-file", "d.txt"]
        for extra in (["--out", "x.spec"], ["--format", "spec"],
                      ["--format", "csv", "--out", "x.csv"]):
            with self.subTest(extra=extra):
                self.assert_exit(2, *(src + extra))

    def test_conv10_log_level_is_applied_and_range_checked(self):
        self.run_cli("--data-file", "d.txt", "--format", "spec", "--out", "x", "--log-level", "4")
        self.set_level.assert_called_once_with(4)
        self.assert_exit(2, "--data-file", "d.txt", "--format", "spec", "--out", "x", "--log-level", "6")

    def test_conv10_no_log_level_leaves_logging_alone(self):
        self.run_cli("--data-file", "d.txt", "--format", "spec", "--out", "x")
        self.set_level.assert_not_called()


class TestConvertSources(ConvertTestCase):
    def test_conv03_manifest_file_source(self):
        result = self.run_cli("--manifest-file", "m.yaml", "--format", "spec", "--out", "x.spec",
                              "--skip-missing-data")
        self.assertEqual(result, 0)
        self.from_manifest.assert_called_once_with("m.yaml", include_metadata=True, skip_missing_data=True)

    def test_conv04_data_file_source_forwards_optional_fields(self):
        self.run_cli("--data-file", "d.txt", "--metadata-file", "d.meta", "--scan-id", "7",
                     "--scan-type", "linear", "--format", "spec", "--out", "x.spec")
        self.from_file.assert_called_once_with(
            "d.txt", metadata_file="d.meta", scan_id="7", scan_type="linear", include_metadata=True)

    def test_conv05_latest_manifest_source_defaults(self):
        self.run_cli("--latest-manifest", "--format", "spec", "--out", "x.spec")
        self.from_latest.assert_called_once_with(
            data_dir=None, manifest_index=0, include_metadata=True, skip_missing_data=False)

    def test_conv05_latest_manifest_source_with_dir_and_index(self):
        self.run_cli("--latest-manifest", "--data-dir", "/data", "--manifest-index", "2",
                     "--format", "spec", "--out", "x.spec")
        self.from_latest.assert_called_once_with(
            data_dir="/data", manifest_index=2, include_metadata=True, skip_missing_data=False)

    def test_conv06_no_metadata_disables_sidecars(self):
        self.run_cli("--manifest-file", "m.yaml", "--no-metadata", "--format", "spec", "--out", "x")
        self.assertFalse(self.from_manifest.call_args.kwargs["include_metadata"])


class TestConvertWriting(ConvertTestCase):
    def test_conv07_spec_writer_options_and_output_path(self):
        self.run_cli("--data-file", "d.txt", "--format", "spec", "--out", "x.spec",
                     "--include-non-numeric", "--include-metadata-monitor")
        self.get_writer.assert_called_once_with(
            "spec", include_non_numeric=True, include_metadata_monitor=True)
        self.writer.write.assert_called_once_with(self.bundle, Path("x.spec"))

    def test_conv07_spec_writer_options_default_off(self):
        self.run_cli("--data-file", "d.txt", "--format", "spec", "--out", "x.spec")
        self.get_writer.assert_called_once_with(
            "spec", include_non_numeric=False, include_metadata_monitor=False)

    def test_conv08_expected_errors_exit_2_with_one_line_message(self):
        for exc in (FileNotFoundError("no such\nfile"), ValueError("bad"), OSError("disk")):
            with self.subTest(exc=type(exc).__name__):
                self.stderr.seek(0)
                self.stderr.truncate()
                self.from_file.side_effect = exc
                self.assert_exit(2, "--data-file", "d.txt", "--format", "spec", "--out", "x")
                message = self.stderr.getvalue()
                self.assertTrue(message.startswith("kiwi_convert: error: "), message)
                self.assertEqual(message.count("\n"), 1)

    def test_conv08_empty_message_falls_back_to_type_name(self):
        self.writer.write.side_effect = ValueError()
        self.assert_exit(2, "--data-file", "d.txt", "--format", "spec", "--out", "x")
        self.assertEqual(self.stderr.getvalue(), "kiwi_convert: error: ValueError\n")

    def test_conv09_unexpected_error_exits_1_with_type_name(self):
        self.writer.write.side_effect = RuntimeError("boom")
        self.assert_exit(1, "--data-file", "d.txt", "--format", "spec", "--out", "x")
        self.assertEqual(self.stderr.getvalue(), "kiwi_convert: error: RuntimeError: boom\n")


class TestKiwi2Spec(unittest.TestCase):
    def test_k2s01_prepends_spec_format_and_program_name(self):
        with patch.object(kiwi2spec, "convert_main", return_value=0) as convert_main:
            self.assertEqual(kiwi2spec.main(["--data-file", "d.txt", "--out", "x.spec"]), 0)
        convert_main.assert_called_once_with(
            ["--format", "spec", "--data-file", "d.txt", "--out", "x.spec"], prog="kiwi2spec")

    def test_k2s02_reads_sys_argv_when_no_argv_given(self):
        with patch.object(kiwi2spec, "convert_main", return_value=0) as convert_main, \
                patch("sys.argv", ["kiwi2spec", "--latest-manifest", "--out", "x"]):
            kiwi2spec.main()
        convert_main.assert_called_once_with(
            ["--format", "spec", "--latest-manifest", "--out", "x"], prog="kiwi2spec")

    def test_k2s01_errors_use_kiwi2spec_program_name(self):
        with patch.object(cli, "load_export_bundle_from_scan_file", side_effect=ValueError("bad")), \
                redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit) as ctx:
            kiwi2spec.main(["--data-file", "d.txt", "--out", "x"])
        self.assertEqual(ctx.exception.code, 2)
        self.assertEqual(err.getvalue(), "kiwi2spec: error: bad\n")


if __name__ == "__main__":
    unittest.main(verbosity=2)
