# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin fuer Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Unit tests for the scanconfig CLI (specs CFG-xx).

The template content itself is covered by tests/test_scanconfig.py.
"""

import io
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from unittest.mock import patch

from kiwi_scan.cli import scanconfig as cli

TEMPLATE = "scan_type: linear\n"


class TestScanConfigCLI(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.tmp = stack.enter_context(tempfile.TemporaryDirectory())
        stack.enter_context(patch.object(cli, "default_scan_config_yaml", return_value=TEMPLATE))
        self.stdout = stack.enter_context(redirect_stdout(io.StringIO()))
        self.stderr = stack.enter_context(redirect_stderr(io.StringIO()))
        self.path = os.path.join(self.tmp, "scan.yaml")

    def read(self, path):
        with open(path, encoding="utf-8") as stream:
            return stream.read()

    def test_cfg01_writes_to_stdout_by_default_and_for_dash(self):
        for argv in ([], ["-"]):
            with self.subTest(argv=argv):
                self.stdout.seek(0)
                self.stdout.truncate()
                self.assertEqual(cli.main(argv), 0)
                self.assertEqual(self.stdout.getvalue(), TEMPLATE)

    def test_cfg02_writes_new_file(self):
        self.assertEqual(cli.main([self.path]), 0)
        self.assertEqual(self.read(self.path), TEMPLATE)
        self.assertEqual(self.stdout.getvalue(), "")

    def test_cfg03_existing_file_is_kept_without_force(self):
        with open(self.path, "w", encoding="utf-8") as stream:
            stream.write("keep me\n")
        with self.assertRaises(SystemExit) as ctx:
            cli.main([self.path])
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("use --force to overwrite", self.stderr.getvalue())
        self.assertEqual(self.read(self.path), "keep me\n")

    def test_cfg04_force_overwrites(self):
        for flag in ("--force", "-f"):
            with self.subTest(flag=flag):
                with open(self.path, "w", encoding="utf-8") as stream:
                    stream.write("old\n")
                self.assertEqual(cli.main([flag, self.path]), 0)
                self.assertEqual(self.read(self.path), TEMPLATE)

    def test_cfg05_unwritable_path_is_usage_error(self):
        path = os.path.join(self.tmp, "no", "such", "dir", "scan.yaml")
        with self.assertRaises(SystemExit) as ctx:
            cli.main([path])
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("cannot write", self.stderr.getvalue())

    def test_cfg06_home_is_expanded(self):
        with patch.dict(os.environ, {"HOME": self.tmp}):
            self.assertEqual(cli.main(["~/home.yaml"]), 0)
        self.assertEqual(self.read(os.path.join(self.tmp, "home.yaml")), TEMPLATE)


if __name__ == "__main__":
    unittest.main(verbosity=2)
