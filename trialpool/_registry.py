"""Entry point target for Inspect's ``inspect_ai`` group.

Importing the provider module runs its ``@sandboxenv`` decorator, which
registers the ``trialpool`` sandbox type.
"""

from trialpool.provider import TrialpoolSandboxEnvironment

__all__ = ["TrialpoolSandboxEnvironment"]
