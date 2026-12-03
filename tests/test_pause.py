"""Running jobs pause at their owner's storage quota; a job paused too long is stopped (pause.py; hydrowf-core
design user-data.md 6.3)."""
import threading
from dataclasses import replace
from datetime import timedelta

import pytest
from hera.exceptions import InternalServerError, NotFound
from pygeoapi.process.base import JobNotFoundError
from starlette.testclient import TestClient
from test_app import token
from test_data import auth
from test_data import client, presigner, registry, sts  # noqa: F401 (fixtures the route tests use)
from test_manager import ME, MINE, SOMEONE, FakeRuntime, manager, utc
from test_quota import SIZES, usage

from hydrowf_core.adapters.argo_runtime import STOPPED, RunStatus
from hydrowf_ogc import app as service
from hydrowf_ogc import caller, pause
from hydrowf_ogc.manager import job_dict
from hydrowf_ogc.pause import Pauser
from hydrowf_ogc.publish import Unpublishable
from hydrowf_ogc.quota import GB, pause_settings, quota_bytes

NOW = utc(2026, 12, 3, 12, 0, 0)
OVER, UNDER = 6 * GB, 7 * GB             # quotas around SIZES: ME uses 6 GB + 8 bytes
EMPTY = "0c1d2e3f-4a5b-4c6d-8e7f-a0b1c2d3e4f5"   # an owner with nothing stored


def run(name, owner=ME, phase="Running", **fields):
    return RunStatus(name, phase, pipeline="hydrowf/ngiab-simulation", labels={caller.OWNER_LABEL: owner},
                     created_at=utc(2026, 12, 1), **fields)


def paused_for(name, days):
    return run(name, suspended=True, paused_since=NOW - timedelta(days=days))


def pauser(runs, quota=OVER, runtime=None):
    runtime = runtime or FakeRuntime(runs)
    return Pauser(runtime, usage(SIZES, quota), pause_days=2, now=lambda: NOW)


# ---- the watcher


def test_at_the_quota_each_running_job_of_the_owner_is_paused():
    p = pauser([run("a"), run("b", phase="Pending"), run("done", phase="Succeeded"), run("theirs", EMPTY)])
    p.tick()
    assert sorted(p.runtime.changes) == [("suspend", "a"), ("suspend", "b")]


def test_under_the_quota_nothing_is_paused():
    p = pauser([run("a")], quota=UNDER)
    p.tick()
    assert p.runtime.changes == []


def test_an_owner_with_every_job_paused_is_not_listed_again():
    p = pauser([paused_for("a", 1)])
    p.tick()
    assert p.usage.lister.listings == 0 and p.runtime.changes == []


@pytest.mark.parametrize("days, stopped", [(1.9, False), (2, True), (3, True)])
def test_a_job_paused_two_days_is_stopped(days, stopped):
    p = pauser([paused_for("a", days)], quota=UNDER)          # stopped even once the owner has room again
    p.tick()
    assert p.runtime.changes == ([("stop", "a")] if stopped else [])


def test_a_job_whose_step_still_works_is_not_stopped():
    p = pauser([run("a", suspended=True)])                     # paused_since None: the clock hasn't started
    p.tick()
    assert p.runtime.changes == []


def test_an_unreadable_bucket_pauses_nothing():
    p = pauser([run("a")])
    p.usage.lister.down = True
    p.tick()
    assert p.runtime.changes == []


def test_a_kept_usage_at_the_quota_is_listed_afresh_before_pausing():
    # another replica saw the owner delete data and resumed the job; this one still keeps "at the quota"
    p = pauser([run("a")], quota=UNDER)
    p.usage.lister.sizes[f"users/{ME}/runs/j1/run/out/b.nc"] = 2 * GB
    p.usage.of(ME)                                            # kept: over
    del p.usage.lister.sizes[f"users/{ME}/runs/j1/run/out/b.nc"]
    p.tick()
    assert p.runtime.changes == []


def test_one_owner_whose_check_fails_doesnt_spare_the_others():
    p = pauser([run("a"), paused_for("old", 3), run("b", EMPTY)])
    real = p.usage.room

    def room(owner, over=False):
        if owner == EMPTY:
            raise ValueError("a listing answer nobody expected")
        return real(owner, over)
    p.usage.room = room
    p.tick()
    assert sorted(p.runtime.changes) == [("stop", "old"), ("suspend", "a")]


def test_one_job_argo_refuses_doesnt_spare_the_others():
    class Refusing(FakeRuntime):
        def suspend(self, name):
            if name == "a":
                raise RuntimeError("argo-server unreachable")
            super().suspend(name)
    p = pauser([], runtime=Refusing([run("a"), run("b")]))
    p.tick()
    assert p.runtime.changes == [("suspend", "b")]


def test_a_failed_check_doesnt_end_the_watcher():
    done, ticks = threading.Event(), []

    class Flaky:
        def tick(self):
            ticks.append(1)
            if len(ticks) == 1:
                raise RuntimeError("argo-server unreachable")
            done.set()
    pause.watch(Flaky(), 0.001, done)
    assert len(ticks) == 2


# ---- settings


@pytest.mark.parametrize("section, expected", [
    (None, (2, 30)), ({"gb": 50}, (2, 30)), ({"gb": 50, "pause_days": 0.5, "check_seconds": 10}, (0.5, 10))])
def test_pause_settings_default_to_two_days_and_thirty_seconds(section, expected):
    assert pause_settings(section, 2, 30) == expected
    assert section is None or quota_bytes(section) == 50 * GB


@pytest.mark.parametrize("section", [{"gb": 50, "pause_days": 0}, {"gb": 50, "check_seconds": "30"},
                                     {"gb": 50, "pause_days": True}, {"gb": 50, "pause_days": 1e9},
                                     {"gb": 50, "check_seconds": 0.5}])
def test_other_pause_settings_fail_at_startup(section):
    with pytest.raises(ValueError, match="quota"):
        pause_settings(section, 2, 30)


def test_the_watcher_runs_only_with_a_quota():
    m = manager()
    assert m.pauser() is None
    m.usage = usage(SIZES, OVER)
    assert isinstance(m.pauser(), Pauser)


# ---- what the owner sees


def test_a_paused_job_says_why_and_until_when():
    message = job_dict(paused_for("a", 0.5), 2)["message"]
    assert message == ("paused at your storage quota: delete data, then resume the job; it is stopped if still "
                       "paused at 2026-12-05T00:00:00.000000Z")
    assert job_dict(run("a", suspended=True), 2)["status"] == "running"
    assert job_dict(run("a", suspended=True), 2)["message"].startswith("pausing at your storage quota")


def test_a_stopped_job_says_it_was_paused_at_the_quota():
    stopped = run("a", phase="Failed", message=STOPPED)
    assert job_dict(stopped, 2)["message"] == "stopped: paused 2 days at your storage quota (its kept outputs stay)"
    assert job_dict(run("a", phase="Failed", message="child 'run' failed"), 2)["message"] == "child 'run' failed"


def steps_of(r):
    m = manager(FakeRuntime([r]))
    with caller.acting_as(ME, token(sub=ME)):
        return m.get_job_steps(r.name)


def test_a_paused_jobs_steps_say_since_and_until():
    assert steps_of(paused_for("a", 0.5))["paused"] == {"since": "2026-12-03T00:00:00.000000Z",
                                                        "until": "2026-12-05T00:00:00.000000Z"}
    assert steps_of(run("a", suspended=True))["paused"] == {"since": None, "until": None}
    assert "paused" not in steps_of(run("a"))


# ---- resume


def resumed(r, quota=UNDER, down=False):
    m = manager(FakeRuntime([r]))
    m.usage = usage(SIZES, quota)
    m.usage.lister.down = down
    with caller.acting_as(ME, token(sub=ME)):
        return m, m.resume_job(r.name)


def test_a_paused_job_resumes_once_there_is_room():
    m, answer = resumed(paused_for("a", 1))
    assert answer == {"jobID": "a", "status": "running"} and m.runtime.changes == [("resume", "a")]


def test_resuming_reads_the_usage_afresh():
    m = manager(FakeRuntime([paused_for("a", 1)]))
    m.usage = usage(SIZES, UNDER)
    with caller.acting_as(ME, token(sub=ME)):
        m.usage.of(ME)                                   # kept, from before the owner deleted anything
        m.resume_job("a")
    assert m.usage.lister.listings == 2


@pytest.mark.parametrize("r, quota, down, status", [
    (run("a"), UNDER, False, 409),                               # not paused
    (run("a", phase="Failed", message=STOPPED), UNDER, False, 409),   # stopped: too late
    (paused_for("a", 1), OVER, False, 413),                      # still at the quota
    (paused_for("a", 1), UNDER, True, 503),                      # usage unknown: never a resume on a guess
], ids=["running", "stopped", "at-quota", "bucket-down"])
def test_a_resume_is_refused(r, quota, down, status):
    with pytest.raises(Unpublishable) as err:
        resumed(r, quota, down)
    assert err.value.status == status
    if status == 413:
        assert err.value.message["usage"]["total"] == 6 * GB + 8


def test_without_a_quota_no_job_is_resumed():          # nothing here paused it: an operator did
    m = manager(FakeRuntime([paused_for("a", 1)]))
    with pytest.raises(Unpublishable) as err, caller.acting_as(ME, token(sub=ME)):
        m.resume_job("a")
    assert err.value.status == 409 and m.runtime.changes == []


class Overtaken(FakeRuntime):
    """Argo answers the resume after the job was dismissed (NotFound) or stopped (a 500 for a finished run)."""

    def __init__(self, runs, then):
        super().__init__(runs)
        self.then = then

    def resume(self, name):
        if self.then == "dismissed":
            del self.runs[name]
            raise NotFound(name)
        if self.then == "failing":                   # Argo's own 500: the run is still paused
            raise InternalServerError("etcd unavailable", 500)
        self.runs[name] = replace(self.runs[name], phase="Failed", message=STOPPED, suspended=False)
        raise InternalServerError("cannot resume a completed workflow", 500)


@pytest.mark.parametrize("then, refusal", [("dismissed", JobNotFoundError), ("stopped", Unpublishable),
                                           ("failing", InternalServerError)])     # never passed off as a 409
def test_a_resume_overtaken_by_argo_is_a_404_or_409(then, refusal):
    m = manager(Overtaken([paused_for("a", 1)], then))
    m.usage = usage(SIZES, UNDER)
    with pytest.raises(refusal) as err, caller.acting_as(ME, token(sub=ME)):
        m.resume_job("a")
    assert refusal is not Unpublishable or err.value.status == 409


def test_the_resume_route(client):  # noqa: F811
    client.app.state.api.manager.usage.quota = 50 * GB
    runtime = client.app.state.api.manager.runtime
    runtime.runs.update({"a": replace(paused_for("a", 1), labels=MINE), "b": run("b"), "c": paused_for("c", 1)})
    runtime.runs["c"] = replace(runtime.runs["c"], labels={caller.OWNER_LABEL: SOMEONE})
    assert client.post("/ogc/jobs/a/resume", headers=auth(ME)).status_code == 200
    assert client.post("/ogc/jobs/b/resume", headers=auth(ME)).status_code == 409
    assert client.post("/ogc/jobs/c/resume", headers=auth(ME)).status_code == 404        # someone else's
    assert client.post("/ogc/jobs/a/resume").status_code == 401
    assert runtime.changes == [("resume", "a")]


def watchers():
    return [t for t in threading.enumerate() if t.name == "hydrowf-pause"]


def test_the_service_runs_the_watcher_from_startup_to_shutdown_with_a_quota(client):  # noqa: F811
    api = client.app.state.api
    api.config["server"]["manager"]["connection"]["quota"] = {"gb": 50, "check_seconds": 3600}
    with TestClient(service.create_app(api.config, api.openapi, None)):
        running = watchers()
        assert len(running) == 1
    running[0].join(5)
    assert not running[0].is_alive()


def test_without_a_quota_no_watcher_runs(client):  # noqa: F811
    with client:
        assert watchers() == []
