# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin fuer Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Replacement parsing contracts shared by the command-line tools."""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import jinja2

from kiwi_scan.yaml_loader import (
    TemplateConfigError,
    get_env_replacements,
    jinja2_yaml_loader,
    parse_replacements,
    yaml_loader,
)


class TestParseReplacements(unittest.TestCase):
    def test_default_preserves_legacy_handling_of_malformed_entries(self):
        self.assertEqual(
            parse_replacements(["IOC", "PV=signal=raw", "ignored"]),
            {"PV": "signal=raw"},
        )

    def test_strict_rejects_entries_missing_equals(self):
        for entry in ("IOC", "", "IOC:value"):
            with self.subTest(entry=entry):
                with self.assertRaises(ValueError) as caught:
                    parse_replacements(["PV=valid", entry], strict=True)
                self.assertIn(repr(entry), str(caught.exception))
                self.assertIn("KEY=VALUE", str(caught.exception))

    def test_values_keep_equals_empty_values_and_last_duplicate(self):
        for strict in (False, True):
            with self.subTest(strict=strict):
                self.assertEqual(
                    parse_replacements(
                        ["IOC=old", "PV=signal=raw", "EMPTY=", "IOC=new"],
                        strict=strict,
                    ),
                    {"IOC": "new", "PV": "signal=raw", "EMPTY": ""},
                )

    def test_empty_replacements_are_valid(self):
        for strict in (False, True):
            with self.subTest(strict=strict):
                self.assertEqual(parse_replacements([], strict=strict), {})

    def test_environment_replacements_keep_command_precedence(self):
        environment = {
            "KIWI_SCAN_REPLACE_IOC": "environment-ioc",
            "KIWI_SCAN_REPLACE_EMPTY": "",
            "OTHER_REPLACE_IOC": "other-ioc",
            "KIWI_SCAN_DATA_DIR": "/data",
        }
        replacements = parse_replacements(
            ["IOC=cli-ioc", "PV=signal=raw"], strict=True
        )
        with patch.dict(os.environ, environment, clear=True):
            replacements.update(get_env_replacements("KIWI_SCAN"))
        self.assertEqual(
            replacements,
            {"IOC": "environment-ioc", "PV": "signal=raw", "EMPTY": ""},
        )


class TestYamlLoader(unittest.TestCase):
    def test_valid_yaml_expands_replacements_and_keeps_unknown_placeholders(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "scan.yaml"
            path.write_text(
                "pv: '${IOC}:${PV}'\nunknown: '${UNSET}'\n", encoding="utf-8"
            )
            data = yaml_loader(
                str(path),
                parse_replacements(["IOC=TEST", "PV=signal=raw"], strict=True),
            )
        self.assertEqual(data, {"pv": "TEST:signal=raw", "unknown": "${UNSET}"})


class TestJinja2YamlLoader(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.shared = self.root / "shared"
        self.shared.mkdir()
        self.main = self.root / "scan.yaml.j2"

    def load(self, source, values=None):
        self.main.write_text(source, encoding="utf-8")
        return jinja2_yaml_loader(str(self.main), values, config_dir=str(self.shared))

    def test_missing_collection_items_stop_rendering(self):
        for expression in ("[MISSING]", '{"sample": MISSING}', "[{'pv': MISSING}]"):
            for suffix in ("", " | tojson"):
                with self.subTest(expression=expression, suffix=suffix), self.assertRaisesRegex(
                    ValueError, "MISSING.*line 1"
                ):
                    self.load("data: {{ " + expression + suffix + " }}")
        self.assertEqual(self.load("pv: {{ [IOC | default('SIM')] }}"), {"pv": ["SIM"]})

    def test_constructor_errors_report_rendered_location_without_values(self):
        for scalar in ("!!bool BADVALUE", "!!timestamp BADVALUE", '!!int ""', '!!float ""', "2026-02-31"):
            with self.subTest(scalar=scalar), self.assertRaisesRegex(
                ValueError, "Invalid YAML.*line 2, column 4"
            ) as caught:
                self.load("# test\nv: {{ VALUE }}", {"VALUE": scalar})
            self.assertNotIn("BADVALUE", str(caught.exception))
            self.assertIsNotNone(caught.exception.__cause__)

    def test_bad_shared_root_is_only_consulted_when_needed(self):
        loop = self.root / "loop"
        try:
            loop.symlink_to(loop, target_is_directory=True)
        except (NotImplementedError, OSError) as exc:
            self.skipTest(f"Cannot create symlinks: {exc}")
        (self.root / "local.j2").write_text("pv: local", encoding="utf-8")
        for text in ("pv: local", '{% include "local.j2" %}'):
            self.main.write_text(text, encoding="utf-8")
            self.assertEqual(jinja2_yaml_loader(str(self.main), config_dir=str(loop)), {"pv": "local"})
        self.main.write_text('{% include "absent.j2" %}', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "config_dir.*absent.j2"):
            jinja2_yaml_loader(str(self.main), config_dir=str(loop))

    def test_fragment_diagnostics_preserve_static_identifiers(self):
        fragment = self.shared / "bad.j2"
        for text, reason in (
            ("v: {{ IOC | tojsn }}", "tojsn"),
            ("v: {{ IOC is unknown_test }}", "unknown_test"),
        ):
            fragment.write_text(text, encoding="utf-8")
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "bad.j2.*line 1.*" + reason):
                self.load('{% include "bad.j2" %}')
        fragment.write_bytes(b"\xff")
        with self.assertRaisesRegex(ValueError, "UnicodeDecodeError.*bad.j2"):
            self.load('{% include "bad.j2" %}')
        with self.assertRaisesRegex(ValueError, "UnicodeDecodeError") as caught:
            self.load("{% include NAME %}", {"NAME": "bad.j2"})
        self.assertIn("bad.j2", str(caught.exception))

    def test_duplicates_in_rendered_mappings_only(self):
        (self.shared / "axes.j2").write_text("actuators: {y: {type: sim}}", encoding="utf-8")
        for source in (
            'actuators: {x: {type: sim}}\n{% include "axes.j2" %}',
            'actuators:\n  x: {type: sim}\n  "x": {type: other}',
            'triggers: {before: [{pv: a, pv: b}]}',
            'values: {1: a, 01: b}',
            'metadata_constants: {=: old, "=": new}',
            'base: &d {x: 1, x: 2}\nitems: {<<: *d}',
        ):
            with self.subTest(source=source), self.assertRaisesRegex(
                ValueError, "Duplicate YAML key .+ at rendered line .*first at line"
            ):
                self.load(source)
        self.assertEqual(yaml_loader(str(self.main))["items"], {"x": 2})
        data = self.load("base: &d {x: 1, y: 2}\nitems: {<<: *d, x: 3}")
        self.assertEqual(data["items"], {"x": 3, "y": 2})
        with self.assertRaisesRegex(ValueError, "Invalid YAML"):
            self.load("item: !!python/tuple [1, 2]")

    def test_missing_tojson_input_identifies_nested_fragment_and_line(self):
        (self.shared / "fragments").mkdir()
        (self.shared / "fragments" / "meta.j2").write_text(
            "# Metadata\npv: {{ IOC | tojson }}", encoding="utf-8"
        )
        with self.assertRaisesRegex(ValueError, r"IOC.*fragments/meta\.j2.*line 2"):
            self.load('{% include "fragments/meta.j2" %}', {"X": "a"})
        with self.assertRaisesRegex(ValueError, "IOC.*line 1"):
            self.load("pv: {{ IOC | tojson }}", {"X": "I"})

    def test_dangling_local_links_do_not_select_shared_include(self):
        (self.shared / "nested").mkdir()
        (self.shared / "nested" / "pv.j2").write_text("pv: shared", encoding="utf-8")
        (self.shared / "pv.j2").write_text("pv: shared", encoding="utf-8")
        try:
            (self.root / "pv.j2").symlink_to("target.j2")
            (self.root / "nested").symlink_to("absent", target_is_directory=True)
        except (NotImplementedError, OSError) as exc:
            self.skipTest(f"Cannot create symlinks: {exc}")
        for name in ("pv.j2", "nested/pv.j2"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "broken symlink"):
                self.load('{% include "' + name + '" %}')
        (self.root / "target.j2").write_text("pv: local", encoding="utf-8")
        self.assertEqual(self.load('{% include "pv.j2" %}'), {"pv": "local"})

    def test_default_lookup_does_not_import_scan_runtime(self):
        self.main.write_text('{% include "pv.j2" %}', encoding="utf-8")
        (self.shared / "pv.j2").write_text("pv: shared", encoding="utf-8")
        code = """
import sys
from kiwi_scan.yaml_loader import jinja2_yaml_loader
print(jinja2_yaml_loader(sys.argv[1])["pv"])
print(sorted({"kiwi_scan.scan.tools", "kiwi_scan.scan.common", "epics"} & sys.modules.keys()))
"""
        result = subprocess.run(
            [sys.executable, "-c", code, str(self.main)], check=True, capture_output=True, text=True,
            env={**os.environ, "KIWI_SCAN_CONFIG_DIR": str(self.shared)},
        )
        self.assertEqual(result.stdout.splitlines(), ["shared", "[]"])

    def test_explicit_render_then_one_legacy_pass(self):
        values = {"IOC": "A&B", "PV": "${IOC}:val", "RAW": "{{ IOC }}"}
        data = self.load(
            "rendered: '{{ PV }}'\nlegacy: '${PV}'\nraw: '{{ RAW }}'\n"
            "unknown: '${UNKNOWN}'\nempty: '{{ MISSING | default(\"\") }}'\n",
            values,
        )
        self.assertEqual(data, {
            "rendered": "A&B:val", "legacy": "${IOC}:val",
            "raw": "{{ IOC }}", "unknown": "${UNKNOWN}", "empty": "",
        })
        self.assertEqual(yaml_loader(str(self.main), values)["rendered"], "{{ PV }}")

    def test_tojson_preserves_exponents_and_quoted_text(self):
        text = '1e-06 "2e+20" \\3e-07'
        data = self.load(
            'small: {{ 0.000001 | tojson }}\n'
            'values: {{ {"1e-06": [-1e-7, 1e20, 1.25e-8, 2, LABEL]} | tojson }}',
            {"LABEL": text},
        )
        self.assertEqual(data, {"small": 1e-6, "values": {"1e-06": [-1e-7, 1e20, 1.25e-8, 2, text]}})
        self.assertIsInstance(data["small"], float)
        self.assertIsInstance(data["values"]["1e-06"][3], int)

    def test_legacy_replacement_after_tojson_inserts_raw_quotes(self):
        values = {"DESCRIPTION": "Motor ${NAME}", "NAME": 'The "main" motor'}
        with self.assertRaisesRegex(ValueError, "Invalid YAML.*line 1"):
            self.load("description: {{ DESCRIPTION | tojson }}", values)
        self.assertEqual(
            self.load('description: {{ ("Motor " ~ NAME) | tojson }}', values),
            {"description": 'Motor The "main" motor'},
        )

    def test_invalid_env_directory_only_matters_after_local_miss(self):
        (self.root / "local.j2").write_text("pv: local", encoding="utf-8")
        (self.shared / "pv.j2").write_text("pv: shared", encoding="utf-8")
        with patch.dict(os.environ, {"KIWI_SCAN_CONFIG_DIR": str(self.root / "missing")}), patch(
            "kiwi_scan.yaml_loader.get_scan_config_dir", return_value=str(self.shared)
        ) as fallback:
            self.main.write_text('{% include "local.j2" %}', encoding="utf-8")
            self.assertEqual(jinja2_yaml_loader(str(self.main)), {"pv": "local"})
            self.main.write_text('{% include "pv.j2" %}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "KIWI_SCAN_CONFIG_DIR.*missing.*pv.j2"):
                jinja2_yaml_loader(str(self.main))
            self.assertEqual(self.load('{% include "pv.j2" %}'), {"pv": "shared"})
            fallback.assert_not_called()

    def test_render_errors_include_original_reason_and_location(self):
        for source, cause in (
            ("{% if IOC %}", jinja2.TemplateSyntaxError),
            ("pv: {{ 1 / 0 }}", ZeroDivisionError),
            ("pv: {{ {}.motor }}", jinja2.UndefinedError),
        ):
            with self.subTest(source=source), self.assertRaisesRegex(TemplateConfigError, "line 1") as caught:
                self.load(source)
            error = caught.exception.__cause__
            self.assertIsInstance(error, cause)
            reason = error.message if isinstance(error, jinja2.TemplateSyntaxError) else str(error)
            self.assertIn(reason, str(caught.exception))

    def test_tojson_and_unicode(self):
        value = 'µ 🌕 "quoted"\nline two\x7f\x85\u2028\u2029'
        self.assertEqual(self.load("pv: {{ PV | tojson }}", {"PV": value}), {"pv": value})

    def test_nested_includes_use_same_roots_and_refresh_each_load(self):
        (self.shared / "outer.j2").write_text('{% include "inner.j2" %}', encoding="utf-8")
        (self.shared / "inner.j2").write_text("pv: shared", encoding="utf-8")
        main = '{% include "outer.j2" %}'
        self.assertEqual(self.load(main)["pv"], "shared")
        local = self.root / "inner.j2"
        local.write_text("pv: first", encoding="utf-8")
        original = local.stat()
        self.assertEqual(self.load(main)["pv"], "first")
        local.write_text("pv: other", encoding="utf-8")
        os.utime(local, ns=(original.st_atime_ns, original.st_mtime_ns))
        self.assertEqual(self.load(main)["pv"], "other")

    def test_default_scan_config_directory_and_explicit_override(self):
        (self.shared / "value.j2").write_text("pv: env", encoding="utf-8")
        self.main.write_text('{% include "value.j2" %}', encoding="utf-8")
        with patch.dict(os.environ, {"KIWI_SCAN_CONFIG_DIR": str(self.shared)}):
            self.assertEqual(jinja2_yaml_loader(str(self.main))["pv"], "env")
            with self.assertRaisesRegex(ValueError, "value.j2"):
                jinja2_yaml_loader(str(self.main), config_dir=str(self.root))

    def test_local_error_does_not_fall_through(self):
        (self.shared / "bad.j2").write_text("pv: fallback", encoding="utf-8")
        local = self.root / "bad.j2"
        local.write_text("{% if %}", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "bad.j2.*line 1"):
            self.load('{% include "bad.j2" %}')
        local.unlink()
        local.mkdir()
        with self.assertRaisesRegex(ValueError, "Jinja2"):
            self.load('{% include "bad.j2" %}')

    def test_invalid_templates_fail_with_context_and_preserve_cause(self):
        for source, reason in [
            ("pv: {{ MISSING }}", "MISSING"),
            ("pv: {{ MISSING | tojson }}", "Jinja2"),
            ("{% if %}", "line 1"),
            ('{% include "missing.j2" %}', "missing.j2"),
            ('{% include "/absolute" %}', "Jinja2"),
            ('{% include "../outside" %}', "Jinja2"),
            ('{% include "scan.yaml.j2" %}', "cycle"),
            ("pv: {{ 1 / 0 }}", "Jinja2"),
            ("pv: [", "Invalid YAML"),
        ]:
            with self.subTest(source=source):
                with self.assertRaisesRegex(ValueError, reason) as caught:
                    self.load(source)
                self.assertIn(str(self.main), str(caught.exception))
                self.assertIsNotNone(caught.exception.__cause__)

    def test_invalid_roots_and_missing_file(self):
        with self.assertRaises(FileNotFoundError):
            jinja2_yaml_loader(str(self.main))
        for source in ("", "42", "[1, 2]"):
            with self.subTest(source=source), self.assertRaisesRegex(TypeError, "mapping"):
                self.load(source)

    def test_invalid_yaml_does_not_disclose_rendered_source(self):
        with self.assertRaisesRegex(ValueError, "Invalid YAML") as caught:
            self.load("pv: [{{ SECRET }}", {"SECRET": "SENTINEL"})
        self.assertNotIn("SENTINEL", str(caught.exception))

    def test_alternative_includes_report_all_candidates(self):
        for names, reason in (
            ('["local.j2", "default.j2"]', "local.j2.*default.j2"),
            ("[]", "include not found"),
        ):
            with self.subTest(names=names), self.assertRaisesRegex(ValueError, reason + ".*line 1"):
                self.load("{% include " + names + " %}")
        (self.shared / "default.j2").write_text("pv: fallback", encoding="utf-8")
        self.assertEqual(self.load('{% include ["local.j2", "default.j2"] %}'), {"pv": "fallback"})

    def test_undefined_include_stops_before_existing_fallback(self):
        (self.shared / "default.j2").write_text("pv: fallback", encoding="utf-8")
        for names in ('[UNKNOWN, "default.j2"]', '["missing.j2", UNKNOWN, "default.j2"]'):
            with self.subTest(names=names), self.assertRaisesRegex(TemplateConfigError, "UNKNOWN.*line 1") as caught:
                self.load("{% include " + names + " %}")
            self.assertIsInstance(caught.exception.__cause__, jinja2.UndefinedError)
        for source in ('{% include ["default.j2", UNKNOWN] %}', '{% include UNKNOWN | default("default.j2") %}'):
            self.assertEqual(self.load(source), {"pv": "fallback"})

    def test_missing_mapping_with_items_produces_no_entries(self):
        source = "count: {{ MISSING | items | list | length }}"
        self.assertEqual(self.load(source), {"count": 0})

    def test_tojson_rejects_nonfinite_numbers_but_keeps_strings(self):
        for value in ("nan", "inf", "-inf"):
            with self.subTest(value=value):
                for expr in ("V | float", '{"values": [V | float]}'):
                    with self.assertRaisesRegex(TemplateConfigError, "line 1") as caught:
                        self.load("v: {{ " + expr + " | tojson }}", {"V": value})
                    self.assertIsInstance(caught.exception.__cause__, ValueError)
                self.assertEqual(self.load("v: {{ V | tojson }}", {"V": value}), {"v": value})

        # Constant expressions may fail during Jinja2 compilation before serialization.
        with self.assertRaisesRegex(ValueError, "Jinja2.*line 1"):
            self.load('v: {{ "inf" | float | tojson }}')

    def test_numeric_filters_use_standard_jinja_defaults(self):
        source = "text: {{ V | tojson }}\nnumber: {{ V | float | tojson }}\ninteger: {{ V | int }}"
        self.assertEqual(self.load(source, {"V": "1.25"}), {"text": "1.25", "number": 1.25, "integer": 1})
        self.assertEqual(self.load(source, {"V": "bad"}), {"text": "bad", "number": 0.0, "integer": 0})

    def test_missing_include_shows_computed_filename(self):
        with self.assertRaisesRegex(ValueError, r"include not found: TEST_motors\.yaml"):
            self.load('{% include IOC ~ "_motors.yaml" %}', {"IOC": "TEST"})

    def test_render_interruption_propagates(self):
        with patch("jinja2.Template.render", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.load("detector_pvs: []")


if __name__ == "__main__":
    unittest.main(verbosity=2)
