# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin für Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Calculate scalar columns from explicitly named inputs in the current scan point."""

from __future__ import annotations

import ast
import keyword
import math
from numbers import Integral, Real
from types import CodeType
from typing import Any, Optional, Union

import numpy as np

from kiwi_scan.plugin.base import ScanPlugin
from kiwi_scan.plugin.context import ScanPluginContext
from kiwi_scan.plugin.registry import register_plugin


def _scan_number(value: Any) -> Union[int, float]:
    """Return a native real scalar accepted by kiwi-scan's numeric writer."""
    if type(value) is float:
        return value
    if isinstance(value, np.generic):
        if value.dtype.kind in "biu":  # Boolean, signed or unsigned integer
            return int(value)
        if value.dtype.kind == "f":
            number = float(value)
            if math.isinf(number) and np.isfinite(value):
                raise OverflowError("finite reading is outside the scan writer's float range")
            return number
    elif isinstance(value, Integral):
        integer = int(value)
        float(integer)  # Check writer range while keeping integer arithmetic for later columns.
        return integer
    elif isinstance(value, Real):
        return float(value)
    raise TypeError(f"expected a real numeric scalar, got {type(value).__name__}")


def _isfinite(value: Any) -> int:
    """Return a numeric validity flag, including for missing detector readings."""
    try:
        return int(math.isfinite(value))
    except (TypeError, ValueError, OverflowError):
        return 0


_FUNCTIONS = {
    "abs": abs, "min": min, "max": max, "round": round,
    "sqrt": math.sqrt, "sin": math.sin, "cos": math.cos, "tan": math.tan,
    "asin": math.asin, "acos": math.acos, "atan": math.atan, "atan2": math.atan2,
    "log": math.log, "log10": math.log10, "exp": math.exp,
    "floor": math.floor, "ceil": math.ceil, "isfinite": _isfinite,
}
_HISTORY_CALLS = {"diff", "rate"}
_CALLS = set(_FUNCTIONS) | _HISTORY_CALLS
_SCAN_ROW_KEYS = {"idx", "pos", "Position", "TS"}
_GLOBALS = {"__builtins__": {}, **_FUNCTIONS}
_MISSING_SAMPLE = (math.nan, math.nan)  # (value, timestamp)
_ARITHMETIC = (
    ast.Expression, ast.BinOp, ast.UnaryOp, ast.Load, ast.Add, ast.Sub,
    ast.Mult, ast.Div, ast.Pow, ast.Mod, ast.UAdd, ast.USub,
)


def _check_name(name: Any, field: str, taken: set[str]) -> str:
    if not isinstance(name, str) or not name.isidentifier() or keyword.iskeyword(name):
        raise ValueError(f"{field} must be a Python identifier, got {name!r}")
    if name in taken or name in _CALLS or name in {"__builtins__", "__debug__"}:
        raise ValueError(f"{field} {name!r} is already used or reserved")
    return name


def _check_call(call: ast.Call) -> str:
    if not isinstance(call.func, ast.Name) or call.func.id not in _CALLS:
        raise ValueError("only documented calculation functions are allowed")
    name = call.func.id
    count = len(call.args)
    if call.keywords:
        # round(value, ndigits=...) is the one named argument in the scalar API.
        if not (name == "round" and count == 1 and len(call.keywords) == 1
                and call.keywords[0].arg == "ndigits"):
            raise ValueError(f"unsupported keyword arguments for {name}()")
    elif name in ("min", "max"):
        if count < 2:
            raise ValueError(f"{name}() needs at least two scalar arguments")
    elif name in ("log", "round"):
        if count not in (1, 2):
            raise ValueError(f"{name}() needs one or two arguments")
    elif name in ("atan2", "rate"):
        if count != 2:
            raise ValueError(f"{name}() needs exactly two arguments")
    elif count != 1:
        raise ValueError(f"{name}() needs exactly one argument")
    return name


def _compile_expr(expr: Any, available: set[str]) -> CodeType:
    """Validate numeric literals, operators, calls and names before compilation."""
    if not isinstance(expr, str) or not expr.strip():
        raise ValueError("expr must be a non-empty formula string")
    tree = ast.parse(expr.strip(), mode="eval")
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    if sum(_check_call(call) in _HISTORY_CALLS for call in calls) > 1:
        raise ValueError("use at most one diff(value) or rate(value, timestamp) call per column")
    functions = {call.func for call in calls}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            if node not in functions and node.id not in available:
                raise ValueError(f"unknown input {node.id!r}; use an alias or an earlier column")
        elif isinstance(node, ast.Constant):
            if type(node.value) not in (int, float):
                raise ValueError("only numeric literals are allowed")
        elif not isinstance(node, _ARITHMETIC + (ast.Call, ast.keyword)):
            raise TypeError(f"unsupported expression element {type(node).__name__}")
    return compile(tree, "<calc_columns>", "eval")


class _Column:
    """A compiled formula with point-to-point history only when requested."""

    def __init__(self, code: CodeType, first_diff_value: float):
        self.code = code
        self.first_diff_value = first_diff_value
        self.uses_history = not _HISTORY_CALLS.isdisjoint(code.co_names)
        self.globals = _GLOBALS
        if self.uses_history:
            self.globals = dict(_GLOBALS, diff=self._diff, rate=self._rate)
        self.previous: Optional[tuple[float, float]] = None
        self.current: Optional[tuple[float, float]] = None

    def _diff(self, value: Any) -> float:
        current = float(value)
        self.current = (current, math.nan)
        if self.previous is None:
            return self.first_diff_value
        return current - self.previous[0]

    def _rate(self, value: Any, timestamp: Any) -> float:
        current, now = float(value), float(timestamp)
        self.current = (current, now)
        if self.previous is None:
            return math.nan
        previous, then = self.previous
        elapsed = now - then
        if elapsed <= 0 or not math.isfinite(elapsed):
            return math.nan
        slope = (current - previous) / elapsed
        return slope if math.isfinite(slope) else math.nan

    def evaluate(self, context: dict[str, Any]) -> Any:
        if self.uses_history:
            # An error before the history call must leave a gap at this point.
            self.previous, self.current = self.current, _MISSING_SAMPLE
        return eval(self.code, self.globals, context)  # Only the validated numeric grammar.


def _read_aliases(parameters: dict[str, Any]) -> dict[str, str]:
    """Return the explicit mapping from formula names to scan-row keys."""
    for obsolete in ("constants", "sources"):
        if obsolete in parameters:
            raise ValueError(f"{obsolete!r} is unsupported; use aliases and numeric literals")
    aliases = parameters.get("aliases", {})
    if not isinstance(aliases, dict):
        raise ValueError("aliases must map identifiers to current-row keys")  # noqa: TRY004 - YAML configuration error
    for alias, source in aliases.items():
        _check_name(alias, "alias", set())
        if not isinstance(source, str) or not source.strip():
            raise ValueError(f"aliases[{alias!r}] must name a non-empty current-row key")
    return aliases


def _prepare_columns(parameters: dict[str, Any]) -> tuple[dict[str, _Column], dict[str, list[str]]]:
    """Validate the YAML and build the ordered evaluation and input lookup tables."""
    aliases = _read_aliases(parameters)
    available = set(aliases)
    specs = parameters.get("columns")
    if not isinstance(specs, list) or not specs:
        raise ValueError("columns must be a non-empty list of name/expr mappings")
    try:
        first = float(parameters.get("first_diff_value", math.nan))
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("first_diff_value must be numeric") from exc

    columns: dict[str, _Column] = {}
    used: set[str] = set()
    for number, spec in enumerate(specs):
        if not isinstance(spec, dict) or set(spec) != {"name", "expr"}:
            raise ValueError(f"columns[{number}] requires exactly 'name' and 'expr'")
        name = _check_name(spec["name"], f"columns[{number}].name", available)
        if name in _SCAN_ROW_KEYS:
            raise ValueError(f"columns[{number}].name {name!r} is reserved for the scan row")
        try:
            code = _compile_expr(spec["expr"], available)
        except (SyntaxError, TypeError, ValueError) as exc:
            raise ValueError(f"column {name!r}, expr {spec['expr']!r}: {exc}") from exc
        columns[name] = _Column(code, first)
        used.update(code.co_names)
        available.add(name)

    # Several aliases may refer to the same source. Read that source only once.
    inputs: dict[str, list[str]] = {}
    for alias, source in aliases.items():
        if alias in used:
            inputs.setdefault(source, []).append(alias)
    return columns, inputs


@register_plugin("calc_columns")
class CalcColumnsPlugin(ScanPlugin):
    """Calculate columns in YAML order, using numeric literals, aliases and earlier results.

    Example parameters::

        aliases:
          i0: TESTU171PGM1:GetGA1
          i1: TESTU171PGM1:GetGA2
          t1: TS-TESTU171PGM1:GetGA2
        columns:
          - name: transmission
            expr: i1 / i0
          - name: transmission_change
            expr: diff(transmission)
          - name: transmission_valid
            expr: isfinite(transmission)
          - name: signal_angle_rad
            expr: atan2(i1, i0)
          - name: signal_rate
            expr: rate(i1, t1)

    Arithmetic supports +, -, *, /, %, ** and calls to abs, min, max, round,
    sqrt, sin, cos, tan, asin, acos, atan, log, log10, exp, floor and ceil.
    Row inputs must be declared under aliases, even when the alias matches the
    row key. Alias and output names must be distinct Python identifiers.
    The scan reserves idx, pos, Position and TS as output names.
    Inputs and results are real numeric scalars. Missing readings, text
    (including numeric strings), arrays, complex numbers and numbers outside
    the writer's float range yield NaN. Boolean readings become 0 or 1.
    isfinite(x) returns the integer 1 for a finite number and 0 for NaN,
    infinity or a nonnumeric reading. atan2(y, x) gives the angle in radians.

    Each formula can use one history call, either diff(x) or rate(x, t).
    diff subtracts the preceding point's value and uses first_diff_value
    (default NaN) on the first point. rate divides the change in x by the
    elapsed time between consecutive points. Use a numeric timestamp in
    seconds for units per second. The first point, an invalid sample or a
    non-increasing timestamp gives NaN. The next point uses its immediate
    predecessor, including after a clock reset. History resets on scan start.
    """

    def __init__(self, name: str, parameters: Optional[dict[str, Any]] = None,
                 scan: Optional[ScanPluginContext] = None):
        super().__init__(name=name, parameters=parameters, scan=scan)
        self._columns, self._inputs = _prepare_columns(self.parameters)
        self._headers = list(self._columns)
        self._context: dict[str, Any] = dict.fromkeys(self._headers, math.nan)
        for aliases in self._inputs.values():
            self._context.update(dict.fromkeys(aliases, math.nan))
        self._warned: set[str] = set()
        self._warned_sources: set[str] = set()
        self.logger.debug("Prepared formulas in scan order: %s", self.parameters["columns"])
        self.logger.debug("Current-row inputs (source to aliases): %s", self._inputs)

    def on_start(self) -> None:
        for column in self._columns.values():
            column.current = None
        self._warned.clear()
        self._warned_sources.clear()
        self.logger.debug("Starting scan with fresh calculated-column history")

    def get_headers(self, timestamps: bool) -> list[str]:
        return self._headers

    def get_values(self, idx: int, pos: Any) -> list[Any]:
        if self.scan is not None:
            read = self.scan.get_current_row_value
            for source, aliases in self._inputs.items():
                raw = read(source, math.nan)
                try:
                    value = math.nan if raw is None else _scan_number(raw)
                except (TypeError, ValueError, OverflowError) as exc:
                    value = math.nan
                    if source not in self._warned_sources:
                        self._warned_sources.add(source)
                        self.logger.warning("Invalid input %s at point %s: %s (reported once per scan)", source, idx, exc)
                for alias in aliases:
                    self._context[alias] = value

        values = []
        for name, column in self._columns.items():
            try:
                result = _scan_number(column.evaluate(self._context))
            except (ArithmeticError, TypeError, ValueError) as exc:
                result = math.nan
                if name not in self._warned:
                    self._warned.add(name)
                    self.logger.warning("Column %s failed at point %s: %s (reported once per scan)", name, idx, exc)
            self._context[name] = result
            values.append(result)
        return values
