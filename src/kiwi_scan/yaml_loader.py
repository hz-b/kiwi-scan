# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin für Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

from __future__ import annotations

import json
import logging
import os
import re
import traceback
from collections.abc import Iterable, MutableMapping
from pathlib import Path, PureWindowsPath
from typing import Any, Optional, Union

import jinja2
import yaml

logger = logging.getLogger(__name__)
_token_re = re.compile(r'\$\{([^}]+)\}')

def _expand_tokens(raw: str, repl: dict[str, str]) -> str:
    """Replace ${KEY} with its value once. Leave unknown keys unchanged."""
    return _token_re.sub(lambda m: repl.get(m.group(1), m.group(0)), raw)

def yaml_loader(path: str, replacements: Optional[dict[str, str]] = None) -> dict[str,Any]:
    """Read a YAML file, replace any known ${KEY} placeholders and return the parsed data."""
    if not os.path.isfile(path):
        raise FileNotFoundError(path)
    with open(path) as f:
        text = f.read()
    try:
        if replacements: 
            expanded = _expand_tokens(text, replacements)
            data = yaml.safe_load(expanded)
        else:
            data = yaml.safe_load(text)
        return data
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML in {path}: {exc}") from exc


def get_kiwi_config_dir_from_environ() -> Optional[str]:
    """
    Returns the absolute path from KIWI_SCAN_CONFIG_DIR if defined and is a valid directory,
    otherwise returns None.
    """
    dir_path = os.environ.get("KIWI_SCAN_CONFIG_DIR")
    if dir_path and os.path.isdir(dir_path):
        return os.path.abspath(dir_path)
    return None

def get_scan_config_dir() -> str:
    """
    Returns the absolute path to the 'scan_config' directory.
    If KIWI_SCAN_CONFIG_DIR is defined (and valid), returns that directory;
    otherwise returns the original default path.
    """
    kiwi_scan_config_dir = get_kiwi_config_dir_from_environ()
    if kiwi_scan_config_dir is not None:
        return os.path.normpath(kiwi_scan_config_dir)
    pkg_dir = Path(__file__).resolve().parent
    return str(pkg_dir.parent / ".." / "config" / "scan_config")


class TemplateConfigError(ValueError):
    """A template diagnostic suitable for the CLI without dumping rendered text."""


class _TemplateSafeLoader(yaml.SafeLoader):
    """Check explicit keys before PyYAML flattens merges and applies overrides."""

    def construct_object(self, node: yaml.Node, deep: bool = False) -> Any:
        # Explicit scalar tags can raise ordinary Python errors in SafeLoader.
        try:
            return super().construct_object(node, deep)
        except (ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError) as exc:
            raise yaml.constructor.ConstructorError(
                None, None, "invalid scalar", node.start_mark
            ) from exc

    def compose_mapping_node(self, anchor) -> yaml.MappingNode:
        # Check for duplicate YAML keys and report both line numbers if a key appears twice.
        node = super().compose_mapping_node(anchor)
        seen: dict[object, int] = {}
        for key, _ in node.value:
            if not isinstance(key, yaml.ScalarNode):
                continue  # SafeLoader rejects unhashable keys.
            if key.tag == "tag:yaml.org,2002:merge":
                identity = (key.tag, key.value)
            elif key.tag == "tag:yaml.org,2002:value":
                identity = key.value  # SafeLoader converts this tag to a string.
            else:
                identity = self.construct_object(key)
            line = key.start_mark.line + 1
            if identity in seen:
                raise TemplateConfigError(
                    f"Duplicate YAML key {key.value!r} at rendered line {line} (first at line {seen[identity]})"
                )
            seen[identity] = line
        return node


def _read_include(root: Path, name: str) -> Optional[tuple[str, str, None]]:
    """Read an included template. Return None if missing, but fail on broken links or unreadable files."""
    candidate = root / name
    try:
        return candidate.read_text(encoding="utf-8"), name, None
    except FileNotFoundError as exc:
        # ENOENT can mean a dangling link at any level of the local path.
        for part in candidate.relative_to(root).parts:
            root = root / part
            if root.is_symlink() and not root.exists():
                raise TemplateConfigError("broken symlink in include path") from exc
        return None
    except (OSError, UnicodeError) as exc:
        raise TemplateConfigError(f"cannot read include ({type(exc).__name__})") from exc


def _yaml_compatible_json_numbers(text: str) -> str:
    """Write 1e-06 as 1.0e-06 so PyYAML reads a float. Leave quoted text unchanged."""
    # Match entire strings first so numbers inside keys and values are skipped.
    return re.sub(
        r'"(?:[^"\\]|\\.)*"|(?<![\d.])(\d+)(?=e[+-])',
        lambda m: m[0] + ".0" if m[1] else m[0],
        text,
    )


class _ScanEnvironment(jinja2.Environment):
    """Try another include only when the requested file is missing."""

    def select_template(
        self,
        names: Iterable[Union[str, jinja2.Template]],
        parent: Optional[str] = None,
        globals: Optional[MutableMapping[str, Any]] = None,
    ) -> jinja2.Template:
        # Jinja2 normally skips undefined candidates, which can hide a typo.
        missing = []
        for name in names:
            try:
                return self.get_template(name, parent, globals)
            except jinja2.TemplateNotFound:
                missing.append(name)
        if not missing:
            raise jinja2.TemplatesNotFound(message="no include candidates supplied")
        raise jinja2.TemplatesNotFound(missing)


def _template_environment(main: Path, config_dir: Optional[str], filenames: set[str]) -> jinja2.Environment:
    """Use ordered roots for all includes, even when the fragment is nested."""

    class StrictInput(jinja2.StrictUndefined):
        # Python containers use repr() for their elements, bypassing __str__.
        def __repr__(self) -> str:
            return str(self)

    def find_include(name: str) -> Optional[tuple[str, str, None]]:
        relative = PureWindowsPath(name)
        if relative.anchor or ".." in relative.parts:
            raise TemplateConfigError("include paths must be relative without '..'")
        try:
            result = _read_include(main.parent, name)
            if result is None:
                # A mistyped shared directory must never select a different template.
                shared = config_dir if config_dir is not None else os.environ.get("KIWI_SCAN_CONFIG_DIR")
                if shared is None:
                    shared = get_scan_config_dir()
                elif not os.path.isdir(shared):
                    setting = "config_dir" if config_dir is not None else "KIWI_SCAN_CONFIG_DIR"
                    raise TemplateConfigError(f"{setting} must be an existing directory, got {shared!r}")
                result = _read_include(Path(shared), name)
        except TemplateConfigError as exc:
            raise TemplateConfigError(f"{exc}: {name}") from exc
        if result is not None:
            filenames.add(name)
        return result

    def json_default(value: object) -> str:
        if jinja2.is_undefined(value):
            return str(value)  # StrictUndefined reports the missing input by name.
        raise TypeError(f"Cannot serialize {type(value).__name__} to JSON")

    def dump_json(value: object, **kwargs: Any) -> str:
        # Keep non-BMP characters intact and escape YAML control and line breaks.
        text = json.dumps(value, ensure_ascii=False, allow_nan=False, default=json_default, **kwargs)
        text = _yaml_compatible_json_numbers(text)
        return re.sub(r"[\x7f-\x9f\u2028\u2029]", lambda m: f"\\u{ord(m[0]):04x}", text)

    env = _ScanEnvironment(
        loader=jinja2.FunctionLoader(find_include),
        undefined=StrictInput,
        autoescape=False,
        keep_trailing_newline=True,
    )
    # PyYAML does not recombine JSON surrogate pairs into a single code point.
    env.policies["json.dumps_function"] = dump_json
    return env


def _render_error(exc: Exception, filenames: set[str], main_name: str) -> str:
    """Show the filename and line number where rendering failed."""

    if isinstance(exc, jinja2.TemplateSyntaxError):
        name = exc.name or main_name
        return f"syntax error in {name} at line {exc.lineno}: {exc.message}"
    if isinstance(exc, RecursionError):
        return "recursion, check for include cycles"

    location = ""
    for frame, line in traceback.walk_tb(exc.__traceback__):
        filename = frame.f_code.co_filename
        if filename in filenames:
            fragment = main_name if filename == "<template>" else filename
            location = f" in {fragment} at line {line}"
    if isinstance(exc, jinja2.TemplateNotFound):
        return f"include not found: {exc}{location}"
    if isinstance(exc, (jinja2.UndefinedError, TemplateConfigError)):
        return f"{exc}{location}"
    return f"rendering failed ({type(exc).__name__}): {exc}{location}"


def jinja2_yaml_loader(
    path: str,
    replacements: Optional[dict[str, str]] = None,
    *,
    config_dir: Optional[str] = None,
) -> dict[str, Any]:
    """Render a trusted UTF-8 template, expand legacy tokens once and parse YAML."""
    main = Path(path).absolute()
    source = main.read_text(encoding="utf-8")
    filenames = {"<template>"}
    env = _template_environment(main, config_dir, filenames)
    values = replacements or {}
    try:
        rendered = env.from_string(source).render(values)
    except Exception as exc:  # Filters and expressions may raise arbitrary Python errors.
        raise TemplateConfigError(f"Jinja2 {_render_error(exc, filenames, main.name)} ({path})") from exc

    try:
        data = yaml.load(_expand_tokens(rendered, values), Loader=_TemplateSafeLoader)
    except TemplateConfigError as exc:
        raise TemplateConfigError(f"{exc} in {path}") from exc
    except (yaml.YAMLError, RecursionError, ValueError, OverflowError) as exc:
        mark = getattr(exc, "problem_mark", None)
        location = f" at line {mark.line + 1}, column {mark.column + 1}" if mark else ""
        raise TemplateConfigError(f"Invalid YAML rendered from {path}{location} ({type(exc).__name__})") from exc
    if not isinstance(data, dict):
        raise TypeError(f"Configuration root in {path} must be a mapping")
    return data


def parse_replacements(
    replacements_list: list[str], *, strict: bool = False
) -> dict[str, str]:
    """
    Parse the replacement list provided as a command line argument.
    Args:
        replacements_list (list): A list of replacement strings in the format KEY=VALUE.
        strict (bool): Reject entries without '=' instead of ignoring them.
    Returns:
        dict: A dictionary of replacements.
    """
    replacements = {}
    if not replacements_list:
        return replacements
    
    for item in replacements_list:
        if '=' in item:
            key, value = item.split('=', 1)
            replacements[key] = value
        elif strict:
            raise ValueError(f"Replacement {item!r} must have the form KEY=VALUE")
    return replacements

def list_required_replacements(config_dir: str, filenames: Iterable[str]) -> list[str]:
    """
    Lists all unique ${...} replacements used in the given YAML files.

    :param config_dir: Directory where YAML files are located.
    :param filenames: List of YAML file names.
    :return: Sorted list of required replacements (as strings).
    """
    placeholder_pattern = re.compile(r'\$\{([^}]+)\}')
    replacements = set()

    for filename in filenames:
        filepath = os.path.join(config_dir, filename)
        try:
            with open(filepath, 'r', encoding='utf-8') as file:
                content = file.read()
                matches = placeholder_pattern.findall(content)
                replacements.update(matches)
        except FileNotFoundError:
            logger.error("Warning: File not found: %s", filepath)
        except (OSError, UnicodeError, yaml.YAMLError) as exc:
            logger.error("Error reading %s: %s", filepath, exc)

    return sorted(replacements)

def get_replacements_help_and_required(config_dir: str, filenames: Iterable[str]) -> tuple[str, bool]:
    """
    Returns (help_text, required_flag) for argparse, based on replacements in given yaml files.

    :param config_dir: Path to config directory.
    :param filenames: List of yaml filenames.
    :return: (help_text, required_flag)
    """
    replacements = list_required_replacements(config_dir, filenames)

    if replacements:
        help_text = "\nRequired replacements:\n" + "\n".join(
            f"  ${{{r}}}" for r in replacements
        )
    else:
        help_text = "\n(No replacements required)"

    required_flag = bool(replacements)

    return help_text, required_flag

def get_env_replacements(prefix: str) -> dict[str, str]:
    """
    Extract environment variable replacements of the form:
    <prefix>_REPLACE_<KEY>=<VALUE>

    Example:
        If prefix="HASMI_EMILDCM", and env contains:
            HASMI_EMILDCM_REPLACE_IOC_MONO=U171DCM1
        Then:
            returns {"IOC_MONO": "U171DCM1"}

    Args:
        prefix (str): The environment variable prefix (e.g. "HASMI_EMILDCM")

    Returns:
        dict: Mapping of KEY to VALUE
    """
    replacements = {}
    for key, val in os.environ.items():
        match_prefix = f"{prefix}_REPLACE_"
        if key.startswith(match_prefix):
            repl_key = key[len(match_prefix):]
            replacements[repl_key] = val
    return replacements

