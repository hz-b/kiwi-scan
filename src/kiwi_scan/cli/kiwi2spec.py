# SPDX-FileCopyrightText: 2026 Helmholtz-Zentrum Berlin für Materialien und Energie GmbH
# SPDX-License-Identifier: MIT

"""Convenience CLI wrapper for SPEC export."""

import sys
from typing import Optional

from kiwi_scan.cli.convert import main as convert_main


def main(argv: Optional[list[str]] = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    return convert_main(["--format", "spec"] + args, prog="kiwi2spec")


if __name__ == "__main__":
    raise SystemExit(main())
