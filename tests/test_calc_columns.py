# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin für Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Contract tests for the built-in calculated-column plugin."""

import math
import unittest
from unittest.mock import Mock

import numpy as np

from kiwi_scan.datamodels import PluginConfig
from kiwi_scan.plugin.context import ScanPluginContext
from kiwi_scan.plugin.registry import create_plugin
from kiwi_scan.plugin_concrete.calc_columns import CalcColumnsPlugin
from kiwi_scan.scan.point_pipeline import PointPipeline


class TestCalcColumns(unittest.TestCase):
    def setUp(self):
        self.row = {}
        self.scan = Mock(spec=ScanPluginContext)
        self.scan.get_current_row_value.side_effect = self.row.get

    def plugin(self, *columns, aliases=None, **parameters):
        parameters["columns"] = [{"name": name, "expr": expr} for name, expr in columns]
        parameters["aliases"] = aliases or {}
        plugin = CalcColumnsPlugin("calc", parameters, self.scan)
        self.addCleanup(plugin.close)
        return plugin

    def test_calc_columns_is_registered_under_its_yaml_type(self):
        config = PluginConfig(type="calc_columns", parameters={"columns": [{"name": "one", "expr": "1"}]})
        plugin = create_plugin(config, scan=self.scan)
        self.addCleanup(plugin.close)
        self.assertIsInstance(plugin, CalcColumnsPlugin)

    def test_ordered_columns_share_one_read_per_used_source_per_point(self):
        plugin = self.plugin(
            ("total", "x + twin"), ("scaled", "total * 3"),
            aliases={"x": "DET:A", "twin": "DET:A", "unused": "DET:B"},
        )
        headers = plugin.get_headers(False)
        self.assertEqual(headers, ["total", "scaled"])
        self.assertIs(plugin.get_headers(True), headers)
        for idx, source in enumerate((2, 7)):
            self.row["DET:A"] = source
            self.assertEqual(plugin.get_values(idx, None), [2 * source, 6 * source])
        reads = [call.args[0] for call in self.scan.get_current_row_value.call_args_list]
        self.assertEqual(reads, ["DET:A", "DET:A"])
        self.scan.get_current_row_cache.assert_not_called()

    def test_missing_and_nonnumeric_detector_values_become_nan_before_arithmetic(self):
        plugin = self.plugin(
            ("raw", "x"), ("doubled", "2*x"), ("valid", "isfinite(doubled)"),
            aliases={"x": "DET"},
        )
        rows = [
            {}, {"DET": None}, {"DET": "3"}, {"DET": b"3"}, {"DET": 3 + 0j},
            {"DET": 10**400}, {"DET": [3]}, {"DET": np.array(3)},
            {"DET": np.array([3, 4])},
        ]
        for idx, row in enumerate(rows):
            with self.subTest(row=row):
                self.row.clear()
                self.row.update(row)
                raw, doubled, valid = plugin.get_values(idx, None)
                self.assertTrue(math.isnan(raw))
                self.assertTrue(math.isnan(doubled))
                self.assertEqual(valid, 0)
                self.assertEqual(PointPipeline.format_scan_value(raw), "nan")

    def test_python_and_numpy_numeric_scalars_can_be_used_in_formulas(self):
        plugin = self.plugin(("raw", "x"), ("scaled", "x * 2"), aliases={"x": "DET"})
        for source, expected in (
            (True, 1), (np.bool_(False), 0), (3, 3), (np.int32(5), 5),
            (np.uint64(2**64 - 1), 2**64 - 1), (0.25, 0.25), (np.float32(1.5), 1.5),
        ):
            with self.subTest(source=source):
                self.row["DET"] = source
                raw, scaled = plugin.get_values(0, None)
                self.assertIs(type(raw), type(expected))
                self.assertEqual(raw, expected)
                self.assertEqual(scaled, 2 * expected)

    def test_invalid_source_warning_is_reported_once_per_scan(self):
        plugin = self.plugin(("total", "a + b"), aliases={"a": "DET", "b": "DET"})
        self.row["DET"] = "disconnected"
        for _ in range(2):
            plugin.on_start()
            with self.assertLogs(plugin.logger, level="WARNING") as logs:
                for idx in range(3):
                    self.assertTrue(math.isnan(plugin.get_values(idx, None)[0]))
            self.assertEqual(len(logs.records), 1)
            self.assertIn("DET", logs.records[0].getMessage())

    def test_unwritable_results_become_nan_before_later_formulas_use_them(self):
        # Each dependent expression would yield a finite result from the unchecked value.
        for expr, dependent in (("10**400", "bad % 10"), ("(-1)**0.5", "abs(bad)")):
            with self.subTest(expr=expr):
                plugin = self.plugin(("bad", expr), ("next_col", dependent), ("ok", "4"))
                bad, next_col, ok = plugin.get_values(0, None)
                self.assertTrue(math.isnan(bad))
                self.assertTrue(math.isnan(next_col))
                self.assertEqual(PointPipeline.format_scan_value(bad), "nan")
                self.assertEqual(ok, 4)

    def test_reserved_output_names_are_rejected_but_can_be_alias_sources(self):
        for key in ("idx", "pos", "TS", "Position"):
            with self.subTest(key=key):
                with self.assertRaisesRegex(ValueError, key):
                    self.plugin((key, "99"))
                self.row[key] = 7
                plugin = self.plugin(("observed", "source"), aliases={"source": key})
                self.assertEqual(plugin.get_values(0, None), [7])

    def test_isfinite_flag_and_atan2_quadrants(self):
        plugin = self.plugin(
            ("valid", "isfinite(y)"), ("angle", "atan2(y, x)"),
            aliases={"x": "X", "y": "Y"},
        )
        for x, y, angle in ((-1, 1, 3*math.pi/4), (0, -2, -math.pi/2)):
            with self.subTest(x=x, y=y):
                self.row.update(X=x, Y=y)
                valid, measured = plugin.get_values(0, None)
                self.assertIs(type(valid), int)
                self.assertEqual(valid, 1)
                self.assertAlmostEqual(measured, angle)
        for y in (math.inf, -math.inf, math.nan):
            with self.subTest(y=y):
                self.row["Y"] = y
                self.assertEqual(plugin.get_values(1, None)[0], 0)

    def test_rate_and_diff_use_separate_histories_and_restart_at_scan_start(self):
        plugin = self.plugin(
            ("change", "diff(2*x)"), ("speed", "rate(x, t)"),
            aliases={"x": "DET", "t": "TS-DET"}, first_diff_value=-1,
        )
        # After a repeated or backward timestamp the next interval starts at that sample.
        samples = [
            (2, 10, -1, None), (8, 12, 12, 3), (10, 12, 4, None),
            (20, 9, 20, None), (22, 10, 4, 2),
        ]
        for run in range(2):
            plugin.on_start()
            for idx, (value, time, expected_change, expected_rate) in enumerate(samples):
                with self.subTest(run=run, idx=idx):
                    self.row.update({"DET": value, "TS-DET": time})
                    change, rate = plugin.get_values(idx, None)
                    self.assertEqual(change, expected_change)
                    if expected_rate is None:
                        self.assertTrue(math.isnan(rate))
                    else:
                        self.assertEqual(rate, expected_rate)

    def test_rate_does_not_bridge_a_point_where_its_argument_failed(self):
        plugin = self.plugin(("speed", "rate(12 / x, t)"), aliases={"x": "DET", "t": "TS-DET"})
        rates = []
        for idx, divisor in enumerate((1, 0, 2, 3)):
            self.row.update({"DET": divisor, "TS-DET": idx})
            rates.append(plugin.get_values(idx, None)[0])
        self.assertTrue(all(math.isnan(rate) for rate in rates[:3]))
        self.assertEqual(rates[3], -2)

    def test_invalid_formulas_fail_at_construction(self):
        for expr in (
            "Position", "later + 1", "x.real", "sqrt(", "atan2(x)", "isfinite()",
            "rate(x)", "diff(x) + rate(x, x)", "diff(x) + diff(x)",
        ):
            with self.subTest(expr=expr), self.assertRaisesRegex(ValueError, "result"):
                self.plugin(("result", expr), ("later", "1"), aliases={"x": "DET"})

    def test_invalid_column_configuration_fails_at_construction(self):
        valid = {"name": "out", "expr": "1"}
        for parameters in (
            {"columns": []},
            {"columns": [{"name": "out", "diff": "x"}]},
            {"columns": [{"name": "out", "derivative": "x"}]},
            {"columns": [valid, valid]},
            {"columns": [valid], "aliases": {"out": "DET"}},
            {"columns": [valid], "aliases": {"bad-name": "DET"}},
            {"columns": [valid], "sources": {"x": "DET"}},
        ):
            with self.subTest(parameters=parameters), self.assertRaises(ValueError):
                CalcColumnsPlugin("calc", parameters, self.scan)


if __name__ == "__main__":
    unittest.main(verbosity=2)
