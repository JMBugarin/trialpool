"""The console script exists and refuses to pretend before it is implemented."""

import pytest

from trialpool.cli import NOT_IMPLEMENTED, main


@pytest.mark.parametrize(
    "argv",
    [
        ["gc", "--run-id", "abc"],
        ["connect", "--claim", "tp-x-0"],
        ["template", "check", "python-312"],
    ],
)
def test_subcommands_exit_not_implemented(
    argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(argv) == NOT_IMPLEMENTED
    assert "not implemented" in capsys.readouterr().err


def test_gc_requires_run_id() -> None:
    with pytest.raises(SystemExit) as exc:
        main(["gc"])
    assert exc.value.code == 2
