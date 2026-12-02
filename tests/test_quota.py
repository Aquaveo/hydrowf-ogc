"""A user's storage and its quota (hydrowf-core design user-data.md 6.3; quota.py)."""
import math

import pytest
from botocore.exceptions import EndpointConnectionError
from test_app import token
from test_data import auth
from test_data import client, presigner, registry, sts  # noqa: F401 (fixtures the route tests use)
from test_manager import ME, SOMEONE, FakeRuntime, manager, run_with

from hydrowf_ogc import caller
from hydrowf_ogc.data import BucketUnavailable
from hydrowf_ogc.downloads import Presigner
from hydrowf_ogc.manager import OverQuotaToRun, StorageUnknown, Unpublishable
from hydrowf_ogc.quota import GB, OverQuota, Usage, quota_bytes

SIZES = {f"users/{ME}/runs/j1/run/out/a.nc": 3 * GB, f"users/{ME}/runs/j1/run/main.log": 1,
         f"users/{ME}/data/alice/x/1.0.0/c1/f.gpkg": 2 * GB, f"uploads/{ME}/u1/part.bin": GB,
         f"users/{ME}/stray.txt": 7,                                       # not in a part: "other"
         f"users/{ME}x/runs/j9/out": 100 * GB,                             # a sub that only starts like ME's
         f"uploads/{ME}x/u9/f": 100 * GB, f"uploads/{SOMEONE}/u9/f": 100 * GB,   # others' uploads
         f"users/{SOMEONE}/data/bob/y/1.0.0/c1/f": 100 * GB, "platform/hydrowf/z/1.0.0/c1/f": 100 * GB}


class Lister:
    """list_objects_v2 over an in-memory bucket (key -> size), two keys a page. `listings` counts usage
    listings (one users/<sub>/ listing each, with its uploads/<sub>/ listing); `prefixes` every prefix listed."""

    def __init__(self, sizes):
        self.sizes, self.listings, self.prefixes, self.down = dict(sizes), 0, [], False
        self.down_under = None             # a prefix whose listing alone fails

    def get_paginator(self, name):
        lister = self

        class Pages:
            def paginate(self, Bucket, Prefix):
                lister.listings += Prefix.startswith("users/")
                lister.prefixes.append(Prefix)
                found = sorted(k for k in lister.sizes if k.startswith(Prefix))
                for start in range(0, len(found), 2):
                    if lister.down or (lister.down_under and Prefix.startswith(lister.down_under)):
                        raise EndpointConnectionError(endpoint_url="http://s3.test")
                    yield {"Contents": [{"Key": k, "Size": lister.sizes[k]} for k in found[start:start + 2]]}
        return Pages()


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def usage(sizes=SIZES, quota=10 * GB, clock=None):
    return Usage(Lister(sizes), "my-bucket", quota, clock=clock or Clock())


# ---- usage


def test_usage_is_the_users_space_summed_by_part():
    u = usage()
    assert u.of(ME) == {"runs": 3 * GB + 1, "data": 2 * GB, "uploads": GB, "other": 7,
                        "total": 6 * GB + 8, "quota": 10 * GB}
    assert u.lister.prefixes == [f"users/{ME}/", f"uploads/{ME}/"]


def test_usage_is_kept_for_a_minute_and_forgotten_on_demand():
    clock = Clock()
    u = usage(clock=clock)
    u.of(ME)
    u.of(ME)
    assert u.lister.listings == 1
    clock.now = 61
    u.of(ME)
    assert u.lister.listings == 2
    u.forget(ME)
    u.of(ME)
    assert u.lister.listings == 3


def test_a_bucket_that_cant_be_listed_is_never_a_guess_nor_kept():
    u = usage()
    u.lister.down = True
    with pytest.raises(BucketUnavailable):
        u.of(ME)
    u.lister.down = False
    assert u.of(ME)["total"] == 6 * GB + 8


def test_uploads_that_cant_be_listed_are_never_left_out():
    u = usage()
    u.lister.down_under = "uploads/"
    with pytest.raises(BucketUnavailable):
        u.of(ME)                                              # users/ listed fine: no partial answer
    u.lister.down_under = None
    assert u.of(ME)["uploads"] == GB


@pytest.mark.parametrize("quota, over, refused", [
    (7 * GB, False, False),                 # room left
    (6 * GB + 8, False, True),              # at the quota: nothing new
    (6 * GB + 8, True, False),              # ... but what is counted already may move (publishing an upload)
    (6 * GB, True, True),                   # past it: refused either way
], ids=["room", "at-quota", "at-quota-moving", "past-quota"])
def test_room_is_refused_at_the_quota(quota, over, refused):
    u = usage(quota=quota)
    if refused:
        with pytest.raises(OverQuota, match=r"you're using 6\.0 of") as err:
            u.room(ME, over=over)
        assert err.value.usage["total"] == 6 * GB + 8
    else:
        u.room(ME, over=over)


def test_without_a_quota_nothing_is_listed_to_check():
    u = usage(quota=None)
    u.room(ME)
    assert u.lister.listings == 0


@pytest.mark.parametrize("section, expected", [(None, None), ({"gb": 50}, 50 * GB), ({"gb": 0.5}, GB // 2)])
def test_a_quota_is_a_number_of_gb(section, expected):
    assert quota_bytes(section) == expected


@pytest.mark.parametrize("section", [{"gb": 0}, {"gb": 1e-10}, {"gb": -1}, {"gb": "50"}, {"gb": True}, {"gb": math.nan},
                                     {"gb": 1, "days": 2}, {}, [50], 50])
def test_any_other_quota_fails_at_startup(section):
    with pytest.raises(ValueError, match="quota"):
        quota_bytes(section)


# ---- what is refused


class FakeUploads:
    def __init__(self):
        self.calls = []

    def start(self, owner):
        self.calls.append("start")
        return {"upload_id": "u"}

    def publish(self, owner, groups, token, upload_id, request, item_from=None):
        self.calls.append("publish")
        return {"id": "alice/x"}


def quota_manager(quota, sizes=SIZES, runtime=None):
    m = manager(runtime)
    m.usage, m.uploads = usage(sizes, quota), FakeUploads()
    return m


def as_me(m, method, *args):
    with caller.acting_as(ME, token(sub=ME)):
        return getattr(m, method)(*args)


def test_upload_keys_are_refused_at_the_quota_with_the_usage():
    m = quota_manager(6 * GB)
    with pytest.raises(Unpublishable) as err:
        as_me(m, "start_upload")
    assert err.value.status == 413 and err.value.message["usage"]["total"] == 6 * GB + 8
    assert m.uploads.calls == []
    assert as_me(quota_manager(7 * GB), "start_upload") == {"upload_id": "u"}


@pytest.mark.parametrize("request_, quota, published", [
    ({"id": "alice/x"}, 6 * GB + 8, True),                   # at the quota: the upload is counted already
    ({"id": "alice/x"}, 6 * GB, False),                      # past it
    ({"id": "hydrowf/x", "for": "platform"}, 6 * GB, True),  # platform/ has no quota
], ids=["at-quota", "past-quota", "platform"])
def test_publishing_an_upload_is_refused_past_the_quota(request_, quota, published):
    m = quota_manager(quota)
    if published:
        as_me(m, "publish_upload", "a" * 32, request_)
        assert m.uploads.calls == ["publish"]
    else:
        with pytest.raises(Unpublishable) as err:
            as_me(m, "publish_upload", "a" * 32, request_)
        assert err.value.status == 413 and m.uploads.calls == []


def test_publishing_an_upload_forgets_the_usage():
    m = quota_manager(7 * GB)
    as_me(m, "publish_upload", "a" * 32, {"id": "alice/x"})
    as_me(m, "publish_upload", "a" * 32, {"id": "alice/x"})
    assert m.usage.lister.listings == 2                      # listed again after each publish


def test_a_run_is_refused_at_the_quota_and_nothing_is_submitted():
    m = quota_manager(6 * GB, runtime=FakeRuntime())
    with pytest.raises(OverQuotaToRun, match=r"you're using 6\.0 of 6 GB \(runs 3\.0 GB, data 2\.0 GB") as err:
        as_me(m, "execute_process", "hydrowf:ngiab-simulation", run_with("s3://my-bucket/hydrofabric/v2.2/"))
    assert err.value.http_status_code == 413 and m.runtime.submitted == []


def test_a_run_whose_usage_cant_be_read_is_a_503():
    m = quota_manager(7 * GB, runtime=FakeRuntime())
    m.usage.lister.down = True
    with pytest.raises(StorageUnknown) as err:
        as_me(m, "execute_process", "hydrowf:ngiab-simulation", run_with("s3://my-bucket/hydrofabric/v2.2/"))
    assert err.value.http_status_code == 503 and m.runtime.submitted == []


def test_a_run_with_room_is_submitted():
    m = quota_manager(7 * GB, runtime=FakeRuntime())
    as_me(m, "execute_process", "hydrowf:ngiab-simulation", run_with("s3://my-bucket/hydrofabric/v2.2/"))
    assert len(m.runtime.submitted) == 1


# ---- config


def test_a_quota_needs_downloads_to_list_sizes():
    with pytest.raises(ValueError, match="downloads"):
        manager(quota={"gb": 50})


def test_a_quota_is_read_with_the_downloads_keys():
    m = manager(presigner=Presigner("http://s3.test", "k", "s"), quota={"gb": 50})
    assert m.usage.quota == 50 * GB and m.usage.lister is m.presigner.lister


# ---- the route


def test_usage_needs_a_token(client):  # noqa: F811
    assert client.get("/ogc/data/usage").status_code == 401


def test_usage_answers_the_callers_own(client):  # noqa: F811
    response = client.get("/ogc/data/usage", headers=auth(ME))
    assert response.status_code == 200
    assert response.json() == {"runs": 3, "data": 9, "uploads": 0, "other": 0, "total": 12, "quota": None}


def test_usage_is_never_kept_by_a_cache(client):  # noqa: F811
    assert client.get("/ogc/data/usage", headers=auth(ME)).headers["Cache-Control"] == "private, no-store"


def test_usage_of_an_unreachable_bucket_is_a_503(client, presigner):  # noqa: F811
    presigner.down = True
    assert client.get("/ogc/data/usage", headers=auth(ME)).status_code == 503


def test_deleting_an_output_forgets_the_usage():
    from test_deletes import JOB, mine_now, outputs
    m, _, _ = outputs()
    m.usage = usage()
    m.usage.of(ME)
    mine_now(m, "delete_output", JOB, "run", "ngen_run")
    m.usage.of(ME)
    assert m.usage.lister.listings == 2


# ---- review: fresh counts where they matter, the cache's bounds


def test_an_upload_written_after_its_keys_is_counted_when_published():
    m = quota_manager(7 * GB)
    as_me(m, "start_upload")                                  # lists 6 GB: kept for a minute
    m.usage.lister.sizes[f"uploads/{ME}/u2/big.bin"] = 2 * GB
    with pytest.raises(Unpublishable) as err:
        as_me(m, "publish_upload", "a" * 32, {"id": "alice/x"})
    assert err.value.status == 413 and m.uploads.calls == ["start"]


@pytest.mark.parametrize("method, args", [("start_upload", ()), ("publish_upload", ("a" * 32, {"id": "alice/x"}))])
def test_an_unreadable_usage_refuses_uploads(method, args):
    m = quota_manager(7 * GB)
    m.usage.lister.down = True
    with pytest.raises(Unpublishable) as err:
        as_me(m, method, *args)
    assert err.value.status == 503 and m.uploads.calls == []


def test_a_sub_that_cant_upload_is_refused_before_any_listing():
    m = quota_manager(7 * GB)
    with caller.acting_as("alice", token(sub="alice")), pytest.raises(Unpublishable) as err:
        m.start_upload()
    assert err.value.status == 403 and m.usage.lister.listings == 0


def test_a_listing_that_a_forget_overtook_isnt_kept():
    u = usage()

    class Racing(Lister):
        def get_paginator(self, name):
            u.forget(ME)                                      # a delete lands while this lists
            return super().get_paginator(name)
    u.lister = Racing(SIZES)
    u.of(ME)
    u.lister = Lister(SIZES)
    u.of(ME)
    assert u.lister.listings == 1                             # listed again: the raced answer wasn't kept


def test_the_cache_keeps_a_bounded_number_of_users(monkeypatch):
    import hydrowf_ogc.quota as quota
    monkeypatch.setattr(quota, "MAX_USERS", 2)
    u = usage()
    for owner in (ME, SOMEONE, "a-third"):
        u.of(owner)
    assert list(u._known) == [SOMEONE, "a-third"]


def test_withdrawing_data_forgets_the_usage():
    from test_data import MINE as MY_ZARR
    from test_deletes import deleting, mine_now
    m, _, _ = deleting(MY_ZARR)
    m.usage = usage()
    m.usage.of(ME)
    mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    m.usage.of(ME)
    assert m.usage.lister.listings == 2


def test_dismissing_a_job_forgets_the_usage():
    from test_manager import DONE
    m = quota_manager(7 * GB, runtime=FakeRuntime([DONE]))
    as_me(m, "start_upload")
    as_me(m, "delete_job", "job-done")
    as_me(m, "start_upload")
    assert m.usage.lister.listings == 2


def test_anyones_forget_keeps_a_listing_it_overtook_from_being_kept():
    u = usage()

    class Racing(Lister):
        def get_paginator(self, name):
            u.forget(SOMEONE)                                 # another user's publish: a counter, no map
            return super().get_paginator(name)
    u.lister = Racing(SIZES)
    u.of(ME)
    u.lister = Lister(SIZES)
    u.of(ME)
    assert u.lister.listings == 1
