"""The ``trialpool`` command.

Subcommands (DESIGN.md, section 12):

* ``gc --run-id RUN``: delete the claims and holder Leases a run left behind;
* ``connect --handle HANDLE``: open a terminal for a verified sandbox instance;
* ``template check``: verify a SandboxTemplate has the launcher wiring.

``gc`` exits 0 when everything selected was cleaned up, 2 when live or
unverifiable holders were left alone, and 1 on an error. ``connect`` and
``template check`` are not implemented yet: they exit with status 2 and say so.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence

from trialpool import __version__
from trialpool.gc import collect

NOT_IMPLEMENTED = 2


def _nonempty(value: str) -> str:
    if not value:
        raise argparse.ArgumentTypeError("must not be empty")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="trialpool", description=__doc__.splitlines()[0])
    parser.add_argument("--version", action="version", version=f"trialpool {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    gc = commands.add_parser("gc", help="delete the claims and Leases a run left behind")
    gc.add_argument("--run-id", required=True, type=_nonempty)
    gc.add_argument("--namespace", type=_nonempty, help="default: the context's namespace")
    gc.add_argument("--context", type=_nonempty, help="default: the current kubeconfig context")
    gc.add_argument("--force", action="store_true", help="also fence holders that look live")
    gc.add_argument("--dry-run", action="store_true", help="select and report, write nothing")

    connect = commands.add_parser("connect", help="open a terminal for a verified sandbox instance")
    connect.add_argument("--handle", required=True)

    template = commands.add_parser("template", help="SandboxTemplate checks")
    template_commands = template.add_subparsers(dest="template_command", required=True)
    check = template_commands.add_parser("check", help="verify the launcher wiring")
    check.add_argument("name")
    check.add_argument("--namespace")
    check.add_argument("--context")
    return parser


async def run_gc(args: argparse.Namespace) -> int:
    """``trialpool gc`` (DESIGN.md, 12.7)."""
    return await collect(
        "trialpool gc",
        context=args.context,
        namespace=args.namespace,
        run_id=args.run_id,
        force=args.force,
        dry_run=args.dry_run,
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "gc":
        return asyncio.run(run_gc(args))
    print(f"trialpool {args.command}: not implemented yet", file=sys.stderr)
    return NOT_IMPLEMENTED


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
