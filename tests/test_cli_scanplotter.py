# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin fuer Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Unit tests for the scanplotter_cli (specs SP-xx).

Plotting and manifest lookup are mocked, so no window opens and no file is read.
"""

import io
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from unittest.mock import Mock, patch

from kiwi_scan.cli import scanplotter_cli as cli
from kiwi_scan.postmortem import SeriesSpec


class TestParseSeriesArgs(unittest.TestCase):
    def test_sp01_column_only_uses_defaults(self):
        self.assertEqual(cli.parse_series_args(["column=I0"]),
                         [SeriesSpec(file="", column="I0", axis=0, label=None, source_type="scan")])

    def test_sp02_all_keys_are_parsed_and_stripped(self):
        spec = " column = I0 , file = a.txt , axis = 1 , label = cts , type = META "
        self.assertEqual(cli.parse_series_args([spec]),
                         [SeriesSpec(file="a.txt", column="I0", axis=1, label="cts", source_type="meta")])

    def test_sp03_empty_file_value_is_allowed(self):
        self.assertEqual(cli.parse_series_args(["column=I0,file="])[0].file, "")

    def test_sp02_label_value_may_contain_equals(self):
        self.assertEqual(cli.parse_series_args(["column=I0,label=a=b"])[0].label, "a=b")

    def test_sp04_malformed_specs_raise_value_error(self):
        cases = {
            "not key=value": "column",
            "empty key": "=x,column=I0",
            "unknown key": "column=I0,color=red",
            "empty value": "column=",
            "duplicate key": "column=I0,column=I1",
            "missing column": "file=a.txt",
            "axis not int": "column=I0,axis=left",
            "bad type": "column=I0,type=other",
        }
        for name, spec in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                cli.parse_series_args([spec])

    def test_sp05_multiple_specs_keep_order(self):
        result = cli.parse_series_args(["column=A", "column=B,axis=1"])
        self.assertEqual([s.column for s in result], ["A", "B"])
        self.assertEqual([s.axis for s in result], [0, 1])


class TestScanPlotterMain(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.plot = stack.enter_context(patch.object(cli, "plot_postmortem"))
        stack.enter_context(patch.object(cli, "set_valid_logging_level"))
        stack.enter_context(patch.object(cli.logging, "basicConfig"))
        self.resolver = Mock()
        self.resolver.select_file.return_value = "/data/resolved.txt"
        self.resolver.select_manifest.return_value = "/data/manifest_0.yaml"
        self.resolver_cls = stack.enter_context(patch.object(cli, "ManifestResolver"))
        self.resolver_cls.from_env.return_value = self.resolver
        self.resolver_cls.from_manifest_file.return_value = self.resolver
        self.stdout = stack.enter_context(redirect_stdout(io.StringIO()))
        self.stderr = stack.enter_context(redirect_stderr(io.StringIO()))

    def run_cli(self, *arguments):
        with patch("sys.argv", ["scanplotter_cli"] + list(arguments)):
            return cli.main()

    def plotted_config(self):
        self.plot.assert_called_once()
        return self.plot.call_args.kwargs["cfg"]

    def test_sp06_x_column_and_series_are_required(self):
        for argv in (["--series", "column=I0"], ["--x_column", "TS"]):
            with self.subTest(argv=argv), self.assertRaises(SystemExit) as ctx:
                self.run_cli(*argv)
            self.assertEqual(ctx.exception.code, 2)
        self.plot.assert_not_called()

    def test_sp07_explicit_files_skip_manifest_lookup(self):
        self.run_cli("--x_column", "Position", "--series", "column=I0,file=a.txt",
                     "--series", "column=I1,file=b.txt,axis=1")
        cfg = self.plotted_config()
        self.assertEqual(cfg.x_column, "Position")
        self.assertEqual([s.file for s in cfg.series], ["a.txt", "b.txt"])
        self.assertEqual(cfg.join_tolerance, 0.1)
        self.resolver_cls.from_env.assert_not_called()
        self.resolver_cls.from_manifest_file.assert_not_called()

    def test_sp07_join_tolerance_is_forwarded(self):
        self.run_cli("--x_column", "TS", "--series", "column=I0,file=a.txt", "--join-tol", "0.5")
        self.assertEqual(self.plotted_config().join_tolerance, 0.5)

    def test_sp08_auto_file_from_explicit_manifest(self):
        self.run_cli("--x_column", "TS", "--manifest-file", "/data/m.yaml", "--scan-index", "2",
                     "--series", "column=Status,type=meta,file=auto")
        self.resolver_cls.from_manifest_file.assert_called_once_with("/data/m.yaml")
        self.resolver.select_file.assert_called_once_with(
            source_type="meta", manifest_file="/data/m.yaml", manifest_index=0, scan_index=2)
        self.assertEqual(self.plotted_config().series[0].file, "/data/resolved.txt")

    def test_sp09_auto_file_from_data_dir_manifest_index(self):
        self.run_cli("--x_column", "TS", "--manifest-index", "1", "--series", "column=I0")
        self.resolver_cls.from_env.assert_called_once_with()
        self.resolver.select_manifest.assert_called_once_with(1)
        self.resolver.select_file.assert_called_once_with(
            source_type="scan", manifest_file="/data/manifest_0.yaml", manifest_index=1, scan_index=0)

    def test_sp09_manifest_and_auto_values_are_case_insensitive(self):
        for value in ("auto", "AUTO", "manifest", ""):
            with self.subTest(value=value):
                self.plot.reset_mock()
                self.run_cli("--x_column", "TS", "--series", f"column=I0,file={value}")
                self.assertEqual(self.plotted_config().series[0].file, "/data/resolved.txt")

    def test_sp10_errors_become_usage_errors_without_plot(self):
        cases = [
            (["--series", "column=I0,color=red"], None),
            (["--series", "column=I0"], IndexError("no scan")),
            (["--series", "column=I0"], FileNotFoundError("no manifest")),
        ]
        for series, exc in cases:
            with self.subTest(series=series, exc=exc):
                self.resolver.select_file.side_effect = exc
                with self.assertRaises(SystemExit) as ctx:
                    self.run_cli("--x_column", "TS", *series)
                self.assertEqual(ctx.exception.code, 2)
        self.plot.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
