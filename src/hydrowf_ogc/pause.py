"""Pause an owner's running jobs at their storage quota; stop a job paused too long (hydrowf-core design
user-data.md 6.3). No user data is ever deleted to make room.

A step can write past the quota (sizes are only known once it uploads), so every `check_seconds` the watcher
lists the running jobs, and for each owner with one not yet paused reads their usage (quota.Usage, up to its
ttl old): at or over the quota, it suspends each of their running jobs (the step at work finishes and
uploads; no new step starts). The owner deletes data, then resumes a job (ArgoManager.resume_job). A job
paused `pause_days` (RunStatus.paused_since: since it went idle) is stopped: it fails, its kept outputs stay.

pygeoapi config, under server.manager.connection:

    quota: {gb: 50, pause_days: 2, check_seconds: 30}

Every replica of the service runs one; suspending a paused job, or stopping a stopped one, changes nothing. A
replica's kept usage can be older than a resume another replica just allowed, so a kept "at the quota" is listed
afresh before anything is paused.
"""
from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from hydrowf_core.adapters.argo_runtime import RunStatus
from hydrowf_ogc.caller import OWNER_LABEL
from hydrowf_ogc.data import BucketUnavailable
from hydrowf_ogc.quota import OverQuota, Usage

LOGGER = logging.getLogger(__name__)
PAUSE_DAYS = 2
CHECK_SECONDS = 30


def stop_at(run: RunStatus, pause_days: float) -> datetime | None:
    """When a paused run is stopped; None while it isn't paused (or a step it started still works)."""
    return run.paused_since + timedelta(days=pause_days) if run.paused_since else None


class Pauser:
    def __init__(self, runtime, usage: Usage, pause_days: float = PAUSE_DAYS,
                 now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)):
        self.runtime, self.usage, self.pause_days, self._now = runtime, usage, pause_days, now

    def tick(self) -> None:
        """One check: pause the running jobs of each owner at the quota, stop the jobs paused too long."""
        # shortcut: lists every hydrowf workflow, finished ones too (core's list() takes no completed!=true
        # selector); add one when retention keeps enough of them to make a check slow
        running = [run for run in self.runtime.list() if not run.finished and run.labels.get(OWNER_LABEL)]
        owners: dict[str, list[RunStatus]] = {}
        for run in running:
            owners.setdefault(run.labels[OWNER_LABEL], []).append(run)
        for owner, runs in owners.items():
            try:
                self._check(owner, runs)
            except Exception:      # one owner's failure (an S3 error we don't know) mustn't spare the others
                LOGGER.exception("pause: the check of %s failed", owner)

    def _check(self, owner: str, runs: list[RunStatus]) -> None:
        if any(not run.suspended for run in runs) and self._full(owner):
            for run in runs:
                if not run.suspended:
                    self._change(self.runtime.suspend, run, f"{owner} is at the storage quota")
        for run in runs:
            until = stop_at(run, self.pause_days)
            if until is not None and self._now() >= until:
                self._change(self.runtime.stop, run, f"paused since {run.paused_since:%Y-%m-%dT%H:%M:%SZ}")

    def _full(self, owner: str) -> bool:
        """At or over the quota on a fresh listing: a kept "over" may predate what they deleted through another
        replica (whose forget() this one never saw)."""
        try:
            try:
                self.usage.room(owner)
                return False
            except OverQuota:
                self.usage.forget(owner)
                self.usage.room(owner)
                return False
        except OverQuota:
            return True
        except BucketUnavailable as err:            # unknown: never pause on a guess, check again next time
            LOGGER.warning("pause: %s's usage can't be read: %s", owner, err)
            return False

    @staticmethod
    def _change(change: Callable[[str], None], run: RunStatus, why: str) -> None:
        try:
            change(run.name)
        except Exception as err:   # one run Argo refuses (gone, unreachable) mustn't stop the others' check
            LOGGER.warning("pause: %s %s failed: %s", change.__name__, run.name, err)
        else:
            LOGGER.info("pause: %s %s (%s)", change.__name__, run.name, why)


def watch(pauser: Pauser, every: float, done: threading.Event) -> None:
    """Pauser.tick every `every` s until `done` is set; a failed check (Argo unreachable) is logged, and the
    next one tried."""
    while not done.wait(every):
        try:
            pauser.tick()
        except Exception:          # the watcher outlives a failed check: the next may find Argo again
            LOGGER.exception("pause: the check failed")


def start(pauser: Pauser, every: float) -> threading.Event:
    """The watcher in a daemon thread; set the returned event to end it."""
    done = threading.Event()
    threading.Thread(target=watch, args=(pauser, every, done), name="hydrowf-pause", daemon=True).start()
    return done
