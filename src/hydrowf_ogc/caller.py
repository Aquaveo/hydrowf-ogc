"""Who is calling: the owner id a request acts as, from the service (hydrowf_ogc.app) to ArgoManager.

pygeoapi calls the manager with a job id or a process id, never the request, so the caller travels
alongside it in a context variable. The service sets it (acting_as) inside the worker thread that runs
the request's pygeoapi call, for the length of that call, and the manager reads it (owner()).
Everything the manager does for a request runs on that thread: ArgoManager submits synchronously,
unlike pygeoapi's own async handler, which starts a thread of its own.

The owner id is the token's `sub` (Keycloak's user id, a UUID). It becomes the hydrowf/owner label
on the Argo workflow, so it must be a valid Kubernetes label value.

The verified token itself travels too (token()): the registry is read with it, so a caller's own private
pipelines are among their processes (hydrowf_ogc.registry). It is never logged or stored.

So do the token's Keycloak groups (groups()): a platform upload is published only for `tool-authors`, checked
before anything is copied (the registry checks again when it is published).

So does an execute request's `keep` (keep()): the step outputs to keep past the run. It is no part of OGC
API - Processes' execute body, and pygeoapi hands the manager only its `inputs`, `outputs` and
`subscriber`, so the service reads it from the body it already reads (hydrowf_ogc.app). Its `memo` (memo())
travels the same way: false runs every step, reusing no earlier output (hydrowf-core design user-data.md 8).

A draft run's processor (draft()) travels too, for the length of one /drafts/execution call: the pipeline the
caller sent, already checked (ArgoManager.draft_processor). pygeoapi's own execute path then finds it by its
process id (<ns>:<name>@draft), so a draft runs exactly as a published pipeline does.
"""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING

from hydrowf_core.adapters.argo import LABEL_VALUE

if TYPE_CHECKING:                       # processor imports registry, which imports this module
    from hydrowf_ogc.processor import PipelineProcessor

OWNER_LABEL = "hydrowf/owner"

_owner: ContextVar[str | None] = ContextVar("hydrowf_owner", default=None)
_token: ContextVar[str | None] = ContextVar("hydrowf_token", default=None)
_keep: ContextVar[tuple[str, ...]] = ContextVar("hydrowf_keep", default=())
_groups: ContextVar[frozenset[str]] = ContextVar("hydrowf_groups", default=frozenset())
_memo: ContextVar[bool] = ContextVar("hydrowf_memo", default=True)
_draft: ContextVar[PipelineProcessor | None] = ContextVar("hydrowf_draft", default=None)


class NoCaller(RuntimeError):
    """The manager was reached outside a request the service let through (e.g. under `pygeoapi serve`)."""


def owner_from(claims: dict) -> str | None:
    """The owner id of a verified token's claims; None when its `sub` can't be a label value."""
    sub = claims.get("sub")
    return sub if isinstance(sub, str) and sub and LABEL_VALUE.fullmatch(sub) else None


@contextmanager
def acting_as(owner: str, token: str | None = None, keep: tuple[str, ...] = (),
              groups: frozenset[str] = frozenset(), memo: bool = True) -> Iterator[None]:
    """For the length of the block: the caller is `owner`, whose verified bearer token is `token` (naming
    `groups`), and whose execute request keeps `keep` and reuses earlier outputs unless `memo` is false."""
    owner_reset, token_reset, keep_reset = _owner.set(owner), _token.set(token), _keep.set(tuple(keep))
    groups_reset, memo_reset = _groups.set(frozenset(groups)), _memo.set(bool(memo))
    try:
        yield
    finally:
        _memo.reset(memo_reset)
        _groups.reset(groups_reset)
        _keep.reset(keep_reset)
        _token.reset(token_reset)
        _owner.reset(owner_reset)


def owner() -> str:
    """The current request's owner id. Never a default: without one, nothing may be read or run."""
    current = _owner.get()
    if current is None:
        raise NoCaller("no caller: job routes need a verified bearer token")
    return current


def keep() -> tuple[str, ...]:
    """The current execute request's `keep`: "<step>/<output>" names; () when it asked for none."""
    return _keep.get()


def memo() -> bool:
    """Whether the current execute request may reuse earlier outputs (its `memo`, true unless it said false)."""
    return _memo.get()


def groups() -> frozenset[str]:
    """The Keycloak groups the current request's token names (hydrowf_core.auth.groups_from)."""
    return _groups.get()


def identity() -> tuple[str | None, str | None]:
    """(owner id, bearer token) of the current request; (None, None) for an anonymous open read."""
    return _owner.get(), _token.get()


@contextmanager
def drafting(processor: PipelineProcessor) -> Iterator[None]:
    """For the length of the block: the current request runs the draft `processor` (a PipelineProcessor)."""
    reset = _draft.set(processor)
    try:
        yield
    finally:
        _draft.reset(reset)


def draft() -> PipelineProcessor | None:
    """The draft processor the current request runs (drafting); None outside a /drafts/execution call."""
    return _draft.get()
