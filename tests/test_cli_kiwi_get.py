# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin fuer Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Unit tests for the kiwi-get CLI (specs GET-xx).

The detector read is mocked; the YAML file is a real temporary file.
"""

import io
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr
from unittest.mock import patch

from kiwi_scan.cli import kiwi_get as cli
from kiwi_scan.datamodels import ScanConfig


class TestKiwiGetCLI(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.tmp = stack.enter_context(tempfile.TemporaryDirectory())
        self.config_file = self.write_yaml("detector_pvs:\n  - DET:A\n  - DET:B\n")
        self.read = stack.enter_context(patch.object(cli, "print_detector_values", return_value=0))
        self.env = stack.enter_context(patch.object(cli, "get_env_replacements", return_value={}))
        self.stderr = stack.enter_context(redirect_stderr(io.StringIO()))

    def write_yaml(self, text, name="scan.yaml"):
        path = os.path.join(self.tmp, name)
        with open(path, "w", encoding="utf-8") as stream:
            stream.write(text)
        return path

    def assert_usage_error(self, *arguments, message=None):
        with self.assertRaises(SystemExit) as ctx:
            cli.main(list(arguments))
        self.assertEqual(ctx.exception.code, 2)
        if message:
            self.assertIn(message, self.stderr.getvalue())
        self.read.assert_not_called()

    def test_get01_config_file_is_required(self):
        self.assert_usage_error()

    def test_get02_defaults_and_exit_code_passthrough(self):
        self.read.return_value = 1
        self.assertEqual(cli.main(["--config-file", self.config_file]), 1)
        config = self.read.call_args.args[0]
        self.assertIsInstance(config, ScanConfig)
        self.assertEqual(config.detector_pvs, ["DET:A", "DET:B"])
        self.assertEqual(self.read.call_args.kwargs, {
            "read_timeout": None, "connection_timeout": 1.0,
            "output_format": "tsv", "include_timestamps": False,
        })

    def test_get03_options_are_forwarded(self):
        cli.main(["--config-file", self.config_file, "--format", "json", "--timestamps",
                  "--timeout", "0.5", "--connection-timeout", "2"])
        self.assertEqual(self.read.call_args.kwargs, {
            "read_timeout": 0.5, "connection_timeout": 2.0,
            "output_format": "json", "include_timestamps": True,
        })

    def test_get04_replacements_reach_loader_and_env_wins(self):
        self.env.return_value = {"IOC": "FROM_ENV"}
        with patch.object(cli, "yaml_loader", return_value={"detector_pvs": []}) as loader:
            cli.main(["--config-file", self.config_file, "--replace", "IOC=CLI", "DET=D1"])
        self.env.assert_called_once_with("KIWI_SCAN")
        loader.assert_called_once_with(self.config_file, {"IOC": "FROM_ENV", "DET": "D1"})

    def test_get05_missing_config_file_is_usage_error(self):
        self.assert_usage_error("--config-file", os.path.join(self.tmp, "missing.yaml"))

    def test_get06_yaml_must_be_a_mapping(self):
        path = self.write_yaml("- just\n- a list\n", "list.yaml")
        self.assert_usage_error("--config-file", path, message="Configuration must be a YAML mapping")

    def test_get07_actuators_must_be_a_mapping(self):
        path = self.write_yaml("actuators:\n  - x\n", "act.yaml")
        self.assert_usage_error("--config-file", path, message="actuators must be a mapping")

    def test_get08_invalid_format_is_rejected(self):
        self.assert_usage_error("--config-file", self.config_file, "--format", "xml")


if __name__ == "__main__":
    unittest.main(verbosity=2)
