# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin für Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

import argparse
import difflib
import logging
import math
import os
import signal
import sys
from typing import Optional

import kiwi_scan
from kiwi_scan.data.manifestwriter import ManifestWriter
from kiwi_scan.datamodels import ScanConfig, ScanDimension
from kiwi_scan.scan.registry import SCAN_REGISTRY, load_all_scan_types
from kiwi_scan.scan.tools import (
    create_scan_with_config,
    get_scan_config_dir,
    load_scan_configs,
    set_valid_logging_level,
)
from kiwi_scan.yaml_loader import (
    get_env_replacements,
    get_replacements_help_and_required,
    jinja2_yaml_loader,
    parse_replacements,
    yaml_loader,
)

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s - %(filename)s - %(levelname)s - %(message)s"
)


_DIM_REQUIRED_KEYS = {"actuator", "start", "stop", "steps"}
_DIM_OPTIONAL_KEYS = {"velocity"}
_DIM_ALLOWED_KEYS = _DIM_REQUIRED_KEYS | _DIM_OPTIONAL_KEYS


def _validate_dim_args(dim_args: list[str]) -> None:
    """
    Validate --dim syntax/keys before constructing ScanDimension objects.
    ScanDimension.from_dim_args raises low-level exceptions such as
    KeyError for misspelled keys. 
    """
    for spec in dim_args:
        if not spec or not spec.strip():
            raise ValueError("--dim must not be empty")

        kv: dict[str, str] = {}
        for part in spec.split(","):
            part = part.strip()
            if not part:
                raise ValueError(f"Invalid --dim {spec!r}: empty comma-separated field")
            if "=" not in part:
                raise ValueError(
                    f"Invalid --dim {spec!r}: field {part!r} is not KEY=VALUE"
                )
            key, value = part.split("=", 1)
            key = key.strip()
            value = value.strip()
            if not key:
                raise ValueError(f"Invalid --dim {spec!r}: empty key")
            if not value:
                raise ValueError(f"Invalid --dim {spec!r}: empty value for {key!r}")
            if key in kv:
                raise ValueError(f"Invalid --dim {spec!r}: duplicate key {key!r}")
            kv[key] = value

        unknown = sorted(set(kv) - _DIM_ALLOWED_KEYS)
        if unknown:
            details = []
            for key in unknown:
                suggestion = difflib.get_close_matches(key, _DIM_ALLOWED_KEYS, n=1)
                if suggestion:
                    details.append(f"{key!r} (did you mean {suggestion[0]!r}?)")
                else:
                    details.append(repr(key))
            raise ValueError(
                f"Invalid --dim {spec!r}: unknown key(s): {', '.join(details)}. "
                f"Allowed keys are: {', '.join(sorted(_DIM_ALLOWED_KEYS))}"
            )

        missing = sorted(_DIM_REQUIRED_KEYS - set(kv))
        if missing:
            raise ValueError(
                f"Invalid --dim {spec!r}: missing required key(s): {', '.join(missing)}"
            )

        for key in ("start", "stop"):
            try:
                float(kv[key])
            except ValueError as exc:
                raise ValueError(
                    f"Invalid --dim {spec!r}: {key} must be a number, got {kv[key]!r}"
                ) from exc

        try:
            int(kv["steps"])
        except ValueError as exc:
            raise ValueError(
                f"Invalid --dim {spec!r}: steps must be an integer, got {kv['steps']!r}"
            ) from exc

        if "velocity" in kv:
            try:
                float(kv["velocity"])
            except ValueError as exc:
                raise ValueError(
                    f"Invalid --dim {spec!r}: velocity must be a number, got {kv['velocity']!r}"
                ) from exc


def _validate_scan_dimensions(scan_dimensions: list[ScanDimension]) -> None:
    """Validate parsed scan dimensions before executing a scan."""
    for dim in scan_dimensions:
        for key in ("start", "stop", "velocity"):
            value = getattr(dim, key)
            if value is not None and not math.isfinite(value):
                raise ValueError(
                    f"Invalid --dim for actuator {dim.actuator!r}: "
                    f"{key} must be finite, got {value}"
                )

        if dim.steps < 0:
            raise ValueError(
                f"Invalid --dim for actuator {dim.actuator!r}: steps must be >= 0, got {dim.steps}"
            )

        velocity = getattr(dim, "velocity", None)
        if velocity is not None and velocity < 0:
            raise ValueError(
                f"Invalid --dim for actuator {dim.actuator!r}: velocity must be >= 0, got {velocity}"
            )


def _load_config_from_path(
    config_path: str, replacements: dict[str, str], *, config_loader_type: str = "yaml"
) -> ScanConfig:
    """Load one explicit file without guessing its format from its name."""
    if config_loader_type == "jinja2":
        data = jinja2_yaml_loader(config_path, replacements)
    elif config_loader_type == "yaml":
        data = yaml_loader(config_path, replacements)
    else:
        raise ValueError(f"Unknown config loader {config_loader_type!r}, expected yaml or jinja2")

    if not isinstance(data, dict):
        raise TypeError(
            "configuration root must be a mapping, "
            f"got {type(data).__name__}"
        )
    if config_loader_type == "jinja2" and not isinstance(data.get("actuators", {}), dict):
        raise TypeError("actuators must be a mapping")
    return ScanConfig.from_dict(data)


def main(argv: Optional[list[str]] = None) -> int:
    data_dir = os.environ.get("KIWI_SCAN_DATA_DIR")

    # Parse common options first so standalone manifest creation needs no scan config.
    pre_parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    pre_parser.add_argument(
        "--new-manifest",
        "--newmanifest",
        dest="new_manifest",
        action="store_true",
        help="Create and activate an automatically named manifest; optionally run a scan.",
    )
    pre_parser.add_argument(
        "--log-level",
        type=int,
        choices=range(6),
        metavar="0-5",
        help="MBBO record level (0..5) to set log verbosity via scanlib helper",
    )
    pre_parser.add_argument(
        "--config-loader",
        choices=("yaml", "jinja2"),
        help="Configuration format (default: yaml). Use jinja2 only with a trusted --config-file.",
    )
    cfg_group = pre_parser.add_mutually_exclusive_group()
    preset = cfg_group.add_argument("--config", help="Preset configuration name (loaded from config_dir)")
    cfg_group.add_argument("--config-file", help="Path to a YAML config file or a trusted Jinja2 template")
    pre_args, remaining_argv = pre_parser.parse_known_args(argv)

    standalone = pre_args.config is None and pre_args.config_file is None and pre_args.config_loader is None
    if pre_args.new_manifest and standalone and not remaining_argv:
        if pre_args.log_level is not None:
            set_valid_logging_level(pre_args.log_level)
        try:
            path = ManifestWriter.newmanifest(directory=data_dir)
        except (OSError, ValueError) as exc:
            pre_parser.error(f"failed to create manifest: {exc}")
        logger.info("New manifest: %s", path)
        return 0

    load_all_scan_types()

    # Build choices only for presets and help. Explicit files bypass the YAML index.
    cfg_group.required = True
    config_dir = None
    help_requested = "-h" in remaining_argv or "--help" in remaining_argv
    show_presets = help_requested and pre_args.config_file is None
    if pre_args.config_loader != "jinja2" and (pre_args.config is not None or show_presets):
        config_dir = os.environ.get("KIWI_SCAN_CONFIG_DIR")
        if config_dir is None:
            config_dir = get_scan_config_dir()
        try:
            preset.choices = load_scan_configs(config_dir, None).keys()
        except OSError as exc:
            if not help_requested:
                pre_parser.error(f"Cannot read preset directory {config_dir!r}: {exc}")
            logger.warning("Cannot read preset directory %r: %s", config_dir, exc)

    parser = argparse.ArgumentParser(
        description="Perform different types of scans on EPICS PVs.\n"
                    "Examples:\n"
                    "scan_runner --scan_type linear --config mono \\\n"
                    "--dim actuator=energy,start=100,stop=200,steps=5 \\\n"
                    "--dim actuator=gap,start=1.0,stop=2.0,steps=3\n\n"
                    "scan_runner --scan_type linear --config-file /path/to/mono.yaml \\\n"
                    "--dim actuator=energy,start=100,stop=200,steps=5 \n\n"
                    "scan_runner --new-manifest",
        formatter_class=argparse.RawTextHelpFormatter,
        parents=[pre_parser],
    )

    parser.add_argument(
        "--scan_type",
        choices=sorted(SCAN_REGISTRY.keys()),
        default="linear",
        help="Type of scan to perform",
    )

    parser.add_argument(
        "--dim",
        action="append",
        required=True,
        help="Scan dimension in the form: actuator=NAME,start=VAL,stop=VAL,steps=N,velocity=VAL. "
             "Repeat for each parallel/nested dimension."
    )
    parser.add_argument(
        "--replace",
        nargs="*",
        help="List of replacements in the form KEY=NEW_FIELD_VALUE",
        default=[]
    )
    args = parser.parse_args(argv)
    # Only an exact option recognized by the first parser may enable templates.
    if args.config_loader != pre_args.config_loader:
        parser.error("unrecognized arguments: use the full --config-loader option")
    if args.config_file == "":
        parser.error("--config-file must not be empty")
    if args.config_loader == "jinja2" and args.config_file is None:
        parser.error("--config-loader jinja2 requires --config-file")

    if args.log_level is not None:
        set_valid_logging_level(args.log_level)

    # Parse structured input
    try:
        _validate_dim_args(args.dim)
        scan_dimensions = ScanDimension.from_dim_args(args.dim)
        _validate_scan_dimensions(scan_dimensions)
    except (KeyError, TypeError, ValueError) as exc:
        parser.error(str(exc))

    try:
        replacements = parse_replacements(args.replace, strict=True)
    except (TypeError, ValueError) as exc:
        parser.error(f"invalid --replace: {exc}")
    replacements.update(get_env_replacements("KIWI_SCAN"))

    actuators = ScanDimension.get_actuators(scan_dimensions)

    # Resolve config (preset name OR explicit file)
    if args.config_file is not None:
        config_path = os.path.abspath(os.path.expanduser(args.config_file))
        if not os.path.isfile(config_path):
            parser.error(f"--config-file not found: {config_path}")

        try:
            if args.config_loader == "jinja2":
                config = _load_config_from_path(config_path, replacements, config_loader_type="jinja2")
            else:
                # Raw token scanning cannot determine the inputs of a template.
                replacements_help, replace_required = get_replacements_help_and_required(
                    os.path.dirname(config_path), [os.path.basename(config_path)]
                )
                if replace_required:
                    print(replacements_help)
                config = _load_config_from_path(config_path, replacements)
        except (OSError, TypeError, ValueError) as exc:
            parser.error(f"failed to load --config-file {config_path!r}: {exc}")
        config_label = config_path
    else:
        if config_dir is None:
            parser.error("--config requires a preset directory")
        try:
            scan_configs = load_scan_configs(config_dir, replacements)
            config = scan_configs[args.config]
        except (FileNotFoundError, OSError, KeyError, ValueError) as exc:
            parser.error(f"failed to load --config {args.config!r}: {exc}")

        replacements_help, replace_required = get_replacements_help_and_required(
            config_dir,
            [args.config + ".yaml"],
        )
        if replace_required:
            print(replacements_help)

        config_label = args.config

    # Debug output
    logger.info(f"Scan Type: {args.scan_type}")
    if args.config_file:
        logger.info(f"Config File: {config_label}")
    else:
        logger.info(f"Config: {config_label}")
    logger.info("Configuration loader: %s", args.config_loader or "yaml")
    logger.debug("Replacements: %s", replacements)

    logger.info(f"Actuators: {actuators}")
    logger.info("Scan Dimensions:")
    for dim in scan_dimensions:
        logger.info(
            f"  Actuator: {dim.actuator}, "
            f"Start: {dim.start}, "
            f"Stop: {dim.stop}, "
            f"Steps: {dim.steps}, "
            f"Velocity: {dim.velocity}"
        )

    # Override YAML scan_dimensions with CLI scan dimensions (existing behavior)
    config.scan_dimensions = scan_dimensions

    # Validate the scan request before changing the active manifest.
    try:
        config.validate()
        for name in actuators:
            if name not in config.actuators:
                raise ValueError(f"--dim refers to unknown actuator {name!r}. Define it as a mapping in actuators.")
    except (TypeError, ValueError) as exc:
        logger.error("Failed to initialize scan: %s", exc)
        logger.debug("Scan configuration validation traceback", exc_info=True)
        return 1

    if args.new_manifest:
        try:
            path = ManifestWriter.newmanifest(directory=data_dir)
        except (OSError, ValueError) as exc:
            parser.error(f"failed to create manifest: {exc}")
        logger.info("New manifest: %s", path)

    try:
        kiwi_scan.load_all_plugins()
        scan = create_scan_with_config(
            scantype=args.scan_type,
            config=config,
            data_dir=data_dir,
        )
    except Exception as exc:
        logger.error("Failed to initialize scan: %s", exc)
        logger.debug("Scan initialization traceback", exc_info=True)
        return 1

    if scan is None:
        logger.error("Failed to initialize scan: scan factory returned None")
        return 1

    sigint_count = 0

    def _sigint(_signum, _frame):
        nonlocal sigint_count
        sigint_count += 1

        if sigint_count >= 2:
            print(
                "Second Ctrl-C received: interrupting scan_runner.",
                file=sys.stderr,
                flush=True,
            )
            os._exit(130)

        print(
            "Ctrl-C received: stopping scan actuators. "
            "Press Ctrl-C again to interrupt.",
            file=sys.stderr,
            flush=True,
        )
        try:
            scan.stop()
        except Exception:
            logger.exception("Failed to stop scan during Ctrl-C handling")

    previous_sigint_handler = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, _sigint)
    try:
        scan.execute()
    except Exception as exc:
        logger.error("Scan failed: %s", exc)
        logger.debug("Scan failure traceback", exc_info=True)
        try:
            scan.stop()
        except Exception:
            logger.exception("Failed to stop scan after error")
        return 1
    finally:
        try:
            scan.close()
        except Exception:
            logger.exception("Failed to close scan during cleanup")
        finally:
            signal.signal(signal.SIGINT, previous_sigint_handler)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
