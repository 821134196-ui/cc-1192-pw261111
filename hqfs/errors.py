"""Error types for the hierarchical-quota file-system model."""

from __future__ import annotations


class FsError(Exception):
    """Base class for every error the model raises."""


class NotFound(FsError):
    """The named node does not exist."""


class IsADirectory(FsError):
    """An operation that needs a file was given a directory."""


class NotADirectory(FsError):
    """An operation that needs a directory was given a file."""


class AlreadyExists(FsError):
    """A create/move target is already occupied."""


class QuotaExceeded(FsError):
    """A write would push a quota domain over its limit.

    ``domain`` is a human label such as ``"project 2 (beta)"`` or
    ``"directory /alpha/big"``; ``would`` is the usage after the write and
    ``limit`` the configured limit.
    """

    def __init__(self, domain: str, would: int, limit: int) -> None:
        self.domain = domain
        self.would = would
        self.limit = limit
        super().__init__(f"{domain}: usage would be {would} > limit {limit}")


class QuotaClosed(FsError):
    """The project stopped accepting writes while this write held a claim."""


class WriteFailed(FsError):
    """A confirmed write could not land (file moved away, quota closed, ...).

    The failure is final: the bytes and the charge leave nothing behind.
    """


class DestinationClosed(FsError):
    """The move destination project is not accepting incoming subtrees."""


class MoveInProgress(FsError):
    """A structural change would disturb a subtree that is being moved."""


class InvalidMove(FsError):
    """A move request that cannot be honoured (self-move, root, ...)."""


class Timeout(FsError):
    """An operation waited past its deadline and gave up cleanly."""


class CrashInjected(RuntimeError):
    """Raised inside the model to simulate a process exit mid-operation."""
