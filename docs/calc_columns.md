# Calculated scan columns (`calc_columns`)

`calc_columns` adds one numeric output column per formula to each scan
point. It uses values already acquired for the current row and runs synchronously 
in the scan thread.

The plugin is made for situations, when  an EPICS `calc` record on the IOC 
is not practical.

## Enable the plugin

Add `type: calc_columns` under `plugin_configs` as in the example below. 

## Example: 

Add the following to a scan configuration, replacing the PV names with your
incident (`i0`) and transmitted (`i1`) intensity readbacks:

```yaml
detector_pvs:
  - "PV1"
  - "PV2"

plugin_configs:
  - type: calc_columns
    name: beam
    parameters:
      aliases:
        i0: "PV1"
        i1: "PV2"
        t1: "TS-PV2"
      columns:
        - name: transmission
          expr: "i1 / i0"
        - name: transmission_valid
          expr: "isfinite(transmission)"
        - name: transmission_change
          expr: "diff(transmission)"
        - name: intensity_rate
          expr: "rate(i1, t1)"
```

For two consecutive points with the following detector values, the plugin produces:

| `i0` | `i1` | `t1` (s) | `transmission` | `transmission_valid` | `transmission_change` | `intensity_rate` |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 40 | 10.0 | 0.40 | 1 | NaN | NaN |
| 100 | 45 | 10.5 | 0.45 | 1 | 0.05 | 10 |
...

## Configuration and evaluation order

| Parameter | Default | Meaning |
|---|---|---|
| `aliases` | `{}` | Maps each formula input to PVs. |
| `columns` | Required | Evaluation and output order. Each entry has exactly `name` and `expr`. The expression is a YAML string. |

A formula may use numeric literals, declared aliases and results from
**earlier columns in the same point**. In the example, calculating
`transmission` first makes it available to the next two columns. To use a
column from a different plugin, put that plugin earlier in `plugin_configs`
and declare its output name as an alias source.

Use distinct Python identifiers for aliases and column names. Output names
must also avoid the scan keys `idx`, `pos`, `Position`, and `TS`. Function
names are reserved. Unknown formula names, forward references and invalid
expressions are rejected when the plugin is constructed. A valid alias whose
source is missing at acquisition time reads as `NaN`.

## Expressions

| Operation | Syntax or functions |
|---|---|
| Arithmetic | Parentheses, unary `+` and `-`, and binary `+`, `-`, `*`, `/`, `%`, `**` |
| Common math | `abs`, `min`, `max`, `round`, `sqrt`, `floor`, `ceil`, `exp`, `log`, `log10` |
| Trigonometry | `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2(y, x)`. Angles are in radians. |
| Validity | `isfinite(x)` returns integer `1` for a finite number and `0` for `NaN` or infinity. |
| Difference | `diff(x)` returns the current value minus the preceding point's value. |
| Rate | `rate(x, t)` returns the change in `x` divided by the change in `t`. With a timestamp in seconds, the result is in units of `x` per second. |

Each formula can contain **one history call**: either `diff()` or `rate()`.
Each output column keeps its own history, which resets at scan start.
`rate()` requires two consecutive valid samples with increasing timestamps.
A repeated or backward timestamp gives `NaN` for that interval. The next
interval starts at the most recent sample. A missing sample leaves a gap
until there are again two consecutive valid samples.

## Missing or invalid data

The plugin accepts real numeric scalars, including NumPy integer and floating
scalars. Boolean readings become `0` or `1`. Missing readings, text (including
numeric strings), arrays and complex readings become `NaN` before evaluation.
If a formula divides by zero or produces a complex result or an integer too
large for the scan writer, that column publishes `NaN` and the remaining
columns still run. For example, when `i0` is zero, `transmission` is `NaN`
and `transmission_valid` is `0`.

Debug logging shows the formula order and source mappings at startup.
Conversion warnings are reported once per source per scan, and calculation
warnings once per output column per scan.
