"""The ``trialpool`` sandbox environment.

Scaffold: the class registers with Inspect and fixes the public signatures.
The transports and the claim lifecycle land in the next milestones; until
then every operation raises ``NotImplementedError``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal, overload

from inspect_ai.util import (
    ExecResult,
    SandboxConnection,
    SandboxEnvironment,
    SandboxEnvironmentConfigType,
    sandboxenv,
)
from pydantic import BaseModel

from trialpool.config import CONFIG_FILES, TrialpoolConfig

_PENDING = "trialpool: not implemented yet (scaffold)"


def resolve_config(config: SandboxEnvironmentConfigType | None) -> TrialpoolConfig:
    """Turn Inspect's sandbox config (a model or a file path) into ours."""
    if isinstance(config, TrialpoolConfig):
        return config
    if isinstance(config, str):
        return TrialpoolConfig.from_file(Path(config))
    if config is None:
        raise ValueError(
            "trialpool needs a configuration: pass a TrialpoolConfig or a path "
            f"to one of {', '.join(CONFIG_FILES)}"
        )
    raise TypeError(f"unsupported trialpool config type: {type(config).__name__}")


@sandboxenv(name="trialpool")
class TrialpoolSandboxEnvironment(SandboxEnvironment):
    """Runs each sample in a SandboxClaim adopted from an agent-sandbox warm pool."""

    @classmethod
    def config_files(cls) -> list[str]:
        return list(CONFIG_FILES)

    @classmethod
    def config_deserialize(cls, config: dict[str, Any]) -> BaseModel:
        return TrialpoolConfig.model_validate(config)

    @classmethod
    async def sample_init(
        cls,
        task_name: str,
        config: SandboxEnvironmentConfigType | None,
        metadata: dict[str, str],
    ) -> dict[str, SandboxEnvironment]:
        resolve_config(config)
        raise NotImplementedError(_PENDING)

    @classmethod
    async def sample_cleanup(
        cls,
        task_name: str,
        config: SandboxEnvironmentConfigType | None,
        environments: dict[str, SandboxEnvironment],
        interrupted: bool,
    ) -> None:
        raise NotImplementedError(_PENDING)

    async def exec(
        self,
        cmd: list[str],
        input: str | bytes | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        user: str | None = None,
        timeout: int | None = None,  # noqa: ASYNC109 - fixed by Inspect's contract
        timeout_retry: bool = True,
        concurrency: bool = True,
    ) -> ExecResult[str]:
        raise NotImplementedError(_PENDING)

    async def write_file(
        self, file: str, contents: str | bytes, *, user: str | None = None
    ) -> None:
        raise NotImplementedError(_PENDING)

    @overload
    async def read_file(
        self, file: str, text: Literal[True] = True, *, user: str | None = None
    ) -> str: ...

    @overload
    async def read_file(
        self, file: str, text: Literal[False], *, user: str | None = None
    ) -> bytes: ...

    async def read_file(
        self, file: str, text: bool = True, *, user: str | None = None
    ) -> str | bytes:
        raise NotImplementedError(_PENDING)

    async def connection(self, *, user: str | None = None) -> SandboxConnection:
        raise NotImplementedError(_PENDING)
