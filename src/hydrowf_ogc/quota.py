"""A user's storage and its quota (hydrowf-core design user-data.md 6.3).

Usage is the size of everything under users/<sub>/ (job outputs under runs/, published uploads under data/)
and uploads/<sub>/ (uploads in progress, uploads.py), two listings with the reader summed per part and kept per
user for `ttl` seconds. platform/ has no quota.

pygeoapi config, under server.manager.connection (needs `downloads`: its lister reads the sizes):

    quota: {gb: 50, pause_days: 2, check_seconds: 30}     # the last two: pause.py's watcher (defaults)

Over it, new upload keys and executions are refused (413, with the usage); so is publishing an upload while
past it (the upload is already counted: publishing moves it to data/, it adds nothing), checked on a fresh
listing since the upload was written after any kept one. Publishing a kept output adds no bytes and isn't
refused. Deleting data (deletes.py), dismissing a job and publishing an upload forget the caller's kept usage,
so the next check sees what changed (a dismissed job's outputs once Argo's artifact GC has run).
"""
from __future__ import annotations

import math
import threading
import time
from collections import OrderedDict
from collections.abc import Callable

from hydrowf_core.adapters.argo import MAX_KEEP_DAYS
from hydrowf_ogc.data import S3_ERRORS, BucketUnavailable
from hydrowf_ogc.uploads import UPLOADS_PREFIX

GB = 10 ** 9
PARTS = ("runs", "data")                  # users/<sub>/<part>/; anything else there is "other"
TTL = 60                                   # seconds a user's usage is kept
MAX_USERS = 4096                           # users whose usage is kept


class OverQuota(Exception):
    """The caller is at or over their quota: a 413, with their usage."""

    def __init__(self, usage: dict):
        super().__init__(f"you're using {usage['total'] / GB:.1f} of {usage['quota'] / GB:g} GB")
        self.usage = usage


KEYS = {"gb", "pause_days", "check_seconds"}


def positive(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def quota_bytes(section: object) -> int | None:
    """The config's quota.gb in bytes; None without a section. ValueError when it isn't {gb: <a number > 0>},
    with pause_days and check_seconds (pause_settings) the only other keys."""
    if section is None:
        return None
    gb = section.get("gb") if isinstance(section, dict) and "gb" in section and set(section) <= KEYS else None
    if not positive(gb):
        raise ValueError(f"quota: {section!r} is not {{gb: <a number of GB above 0>}}")
    if int(gb * GB) < 1:
        raise ValueError(f"quota: {section!r} is less than a byte")
    return int(gb * GB)


def pause_settings(section: object, pause_days: float, check_seconds: float) -> tuple[float, float]:
    """The config's quota.pause_days and quota.check_seconds (pause.py), each defaulting to the given one; a
    section quota_bytes accepts. ValueError unless pause_days is above 0 and at most MAX_KEEP_DAYS (a stop time
    a datetime can hold), and check_seconds at least 1 (not a busy loop against Argo)."""
    section = section if isinstance(section, dict) else {}
    days, every = section.get("pause_days", pause_days), section.get("check_seconds", check_seconds)
    if not (positive(days) and days <= MAX_KEEP_DAYS and positive(every) and every >= 1):
        raise ValueError(f"quota: pause_days is a number of days above 0 up to {MAX_KEEP_DAYS} and check_seconds "
                         f"one of seconds from 1, not {days!r} and {every!r}")
    return days, every


class Usage:
    """Each user's bytes under users/<sub>/ by part, and under uploads/<sub>/, listed by `lister` (an S3
    client) and kept `ttl` s."""

    def __init__(self, lister, bucket: str, quota: int | None, ttl: float = TTL,
                 clock: Callable[[], float] = time.monotonic):
        self.lister, self.bucket, self.quota, self.ttl, self._clock = lister, bucket, quota, ttl, clock
        self._known: OrderedDict[str, tuple[float, dict]] = OrderedDict()
        self._forgets = 0              # forget() calls, anyone's: a listing that one overtook is never kept
        self._lock = threading.Lock()

    def of(self, owner: str) -> dict:
        """{runs, data, uploads, other, total, quota} in bytes (quota None without one). BucketUnavailable when
        the bucket can't be listed: never a guess."""
        with self._lock:
            known, forgets = self._known.get(owner), self._forgets
        if known is not None and self._clock() < known[0]:
            return dict(known[1])
        usage = self._list(owner)
        with self._lock:
            if self._forgets == forgets:           # nothing deleted or published while it was listed
                self._known[owner] = (self._clock() + self.ttl, usage)
                self._known.move_to_end(owner)
                while len(self._known) > MAX_USERS:
                    self._known.popitem(last=False)
        return dict(usage)

    def _list(self, owner: str) -> dict:
        sizes = dict.fromkeys(PARTS + ("uploads", "other"), 0)
        try:
            prefix = f"users/{owner}/"
            for item in self._objects(prefix):
                part = item["Key"][len(prefix):].split("/", 1)[0]
                sizes[part if part in PARTS else "other"] += item.get("Size", 0)
            sizes["uploads"] = sum(item.get("Size", 0) for item in self._objects(f"{UPLOADS_PREFIX}{owner}/"))
        except S3_ERRORS as err:
            raise BucketUnavailable(str(err)) from err
        return {**sizes, "total": sum(sizes.values()), "quota": self.quota}

    def _objects(self, prefix: str):
        for page in self.lister.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            yield from page.get("Contents", [])

    def room(self, owner: str, over: bool = False) -> None:
        """OverQuota when `owner` is at their quota (`over`: only when past it). Nothing without a quota."""
        if self.quota is None:
            return
        usage = self.of(owner)
        if usage["total"] > self.quota or (not over and usage["total"] >= self.quota):
            raise OverQuota(usage)

    def forget(self, owner: str) -> None:
        """Drop `owner`'s kept usage: their next check lists again."""
        with self._lock:
            self._known.pop(owner, None)
            self._forgets += 1
