"""The ``trialpool`` command.

Subcommands (DESIGN.md, section 12):

* ``gc --run-id RUN``: delete the claims a crashed run left behind;
* ``connect``: open an interactive shell in a sample's sandbox;
* ``template check``: verify a SandboxTemplate has the launcher wiring.

They land with the lifecycle milestone. Until then each one exits with
status 2 and says so, rather than pretending to work.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from trialpool import __version__

NOT_IMPLEMENTED = 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="trialpool", description=__doc__.splitlines()[0])
    parser.add_argument("--version", action="version", version=f"trialpool {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    gc = commands.add_parser("gc", help="delete the claims a crashed run left behind")
    gc.add_argument("--run-id", required=True)
    gc.add_argument("--namespace")
    gc.add_argument("--context")
    gc.add_argument("--force", action="store_true", help="delete even if the run looks live")
    gc.add_argument("--dry-run", action="store_true", help="list, do not delete")

    connect = commands.add_parser("connect", help="open a shell in a sample's sandbox")
    connect.add_argument("--claim", required=True)
    connect.add_argument("--environment", default="default")
    connect.add_argument("--user")
    connect.add_argument("--namespace")
    connect.add_argument("--context")

    template = commands.add_parser("template", help="SandboxTemplate checks")
    template_commands = template.add_subparsers(dest="template_command", required=True)
    check = template_commands.add_parser("check", help="verify the launcher wiring")
    check.add_argument("name")
    check.add_argument("--namespace")
    check.add_argument("--context")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    print(f"trialpool {args.command}: not implemented yet", file=sys.stderr)
    return NOT_IMPLEMENTED


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
