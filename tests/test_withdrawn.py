"""A run naming a data version its owner withdrew is refused, whatever the snapshot still shows
(hydrowf-core design user-data.md 6.4, step 3)."""
from test_app import token
from test_registry_processes import client, fake, runtime  # noqa: F401 (fixtures)

PREPARE = "hydrowf:ngiab-prepare"          # its subset step reads {data: hydrowf/hydrofabric-v2.2@1.0.0}
DATA = ("hydrowf/hydrofabric-v2.2", "1.0.0")
INPUTS = {"outlet": "cat-1", "start": "2020-01-01", "end": "2020-01-02"}


def execute(client):  # noqa: F811
    return client.post(f"/ogc/processes/{PREPARE}/execution", json={"inputs": INPUTS},
                       headers={"Authorization": f"Bearer {token()}", "Prefer": "respond-async"})


def withdraw(fake):  # noqa: F811
    fake.bodies = [b for b in fake.bodies if (b.get("id"), b.get("version")) != DATA]


def test_live_data_passes_on_to_render(client):  # noqa: F811
    response = execute(client)                                 # the shipped entry is Iceberg: render refuses it
    assert response.status_code == 400 and "Argo has no driver for it yet" in response.text


def test_data_withdrawn_since_the_snapshot_refuses_the_run(client, fake, runtime):  # noqa: F811
    assert client.get(f"/ogc/processes/{PREPARE}", params={"f": "json"}).status_code == 200   # snapshot read
    withdraw(fake)                                             # the snapshot still names it for up to ttl
    response = execute(client)
    assert response.status_code == 410, response.text
    assert "data hydrowf/hydrofabric-v2.2@1.0.0 was withdrawn by its owner" in response.text
    assert runtime.submitted == []


def test_a_registry_that_cant_say_refuses_the_run(client, fake, runtime):  # noqa: F811
    assert client.get(f"/ogc/processes/{PREPARE}", params={"f": "json"}).status_code == 200
    fake.down = True                                           # the last snapshot is still served
    response = execute(client)
    assert response.status_code == 503, response.text
    assert runtime.submitted == []
