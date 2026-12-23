import asyncio
import json
import random
import time
from typing import Any

import httpx
import pytest

from hookrelay import verify
from hookrelay.api import create_app
from hookrelay.cli import main
from hookrelay.relay import WAITS, NotFound, Relay, wait_before
from hookrelay.sending import Result, Sender
from hookrelay.worker import Worker

from .conftest import http, receiver

TOKEN = "a-long-enough-token"
FAILED = Result(False, 500, "x", 1)


def worker(relay: Relay, **options: Any) -> Worker:
    return Worker(relay, Sender(allow_private=True, timeout=2), poll_seconds=0.02, **options)


async def make_due(relay: Relay) -> None:
    async with relay.pool.connection() as conn:
        await conn.execute("UPDATE hook_delivery SET next_at = now()")


async def test_a_signed_delivery(relay: Relay) -> None:
    got: list[tuple[dict[str, str], bytes]] = []

    def reply(headers: dict[str, str], body: bytes) -> bytes:
        got.append((headers, body))
        return http(204)

    async with receiver(reply) as port:
        end = await relay.add_endpoint(f"http://127.0.0.1:{port}/in", ["order.*"])
        assert await relay.publish("order.paid", {"id": 7}, "evt_1") == 1
        assert await relay.publish("order.paid", {"id": 7}, "evt_1") == 0
        await worker(relay).drain()
    [(headers, body)] = got
    assert verify(end["secret"], headers, body) == "evt_1"
    assert json.loads(body) == {"type": "order.paid", "data": {"id": 7}}
    assert [d["status"] for d in await relay.deliveries()] == ["delivered"]


async def test_who_gets_what(relay: Relay) -> None:
    for name, events in (
        ("all", ["*"]),
        ("orders", ["order.*"]),
        ("paid", ["order.paid", "order.*"]),
        ("other", ["orders.*", "order", "paid"]),
    ):
        await relay.add_endpoint(f"http://{name}.example/", events)
    await relay.publish("order.paid", {})
    urls = {d["url"] for d in await relay.deliveries()}
    assert urls == {"http://all.example/", "http://orders.example/", "http://paid.example/"}


async def test_publish_in_your_transaction(relay: Relay) -> None:
    await relay.add_endpoint("http://a.example/", ["*"])
    with pytest.raises(RuntimeError):
        async with relay.pool.connection() as conn:
            assert await relay.publish("a", {}, conn=conn) == 1
            raise RuntimeError("the order could not be saved")
    assert await relay.deliveries() == []


async def test_retry_then_success(relay: Relay) -> None:
    answers = [http(500, "oops"), http(503, "later", retry_after="4000"), http(200, "fine")]
    ids = []

    def reply(headers: dict[str, str], _: bytes) -> bytes:
        ids.append(headers["webhook-id"])
        return answers.pop(0)

    async with receiver(reply) as port:
        await relay.add_endpoint(f"http://127.0.0.1:{port}/", ["*"])
        await relay.publish("a", {})
        await worker(relay).drain()
        [item] = await relay.deliveries()
        assert (item["status"], item["attempts"]) == ("pending", 1)
        await worker(relay).drain()
        assert len(answers) == 2  # Not due yet.
        await make_due(relay)
        await worker(relay).drain()
        waited = await relay._all(
            "SELECT extract(epoch FROM next_at - now())::int AS s FROM hook_delivery"
        )
        assert 3900 < waited[0]["s"] <= 4000
        await make_due(relay)
        await worker(relay).drain()
    detail = await relay.delivery(item["id"])
    assert detail["status"] == "delivered"
    assert [a["status"] for a in detail["attempts"]] == [500, 503, 200]
    assert len(set(ids)) == 1  # The receiver can recognize a repeated message.


def test_waits() -> None:
    rng = random.Random(1)
    for attempt, planned in enumerate(WAITS, 1):
        waits = [wait_before(attempt, None, rng) or 0 for _ in range(200)]
        assert planned * 0.8 <= min(waits) < planned < max(waits) <= planned * 1.2
    assert wait_before(len(WAITS) + 1, None, rng) is None
    assert wait_before(1, 600, rng) == 600
    assert wait_before(1, 1e9, rng) == 24 * 3600


async def test_dead_and_replay(relay: Relay) -> None:
    end = await relay.add_endpoint("http://a.example/", ["*"])
    await relay.publish("a", {})
    for number in range(len(WAITS) + 1):
        await make_due(relay)
        [job] = await relay.claim(5, 5, 60)
        assert job.attempts == number
        status = await relay.finish(job, FAILED)
    assert status == "dead"
    await make_due(relay)
    assert await relay.claim(5, 5, 60) == []
    assert await relay.replay_dead(end["id"]) == 1
    [job] = await relay.claim(5, 5, 60)
    await relay.finish(job, Result(True, 200, "", 1))
    await relay.replay(job.delivery)
    assert len(await relay.claim(5, 5, 60)) == 1
    with pytest.raises(NotFound):
        await relay.replay(999_999)


async def test_switching_off(relay: Relay) -> None:
    gone = await relay.add_endpoint("http://gone.example/", ["gone"])
    await relay.publish("gone", {})
    await relay.publish("gone", {})
    [first, _] = await relay.claim(5, 5, 60)
    await relay.finish(first, Result(False, 410, "", 1))
    assert "410" in (await relay.endpoints())[0]["disabled_reason"]
    async with relay.pool.connection() as conn:
        await conn.execute("UPDATE hook_delivery SET next_at = now(), leased_until = NULL")
    assert await relay.claim(5, 5, 60) == []
    await relay.enable(gone["id"])
    jobs = await relay.claim(5, 5, 60)
    assert len(jobs) == 2
    async with relay.pool.connection() as conn:
        await conn.execute("UPDATE hook_endpoint SET failing_since = now() - interval '6 days'")
    await relay.finish(jobs[0], FAILED)
    assert "for days" in (await relay.endpoints())[0]["disabled_reason"]
    await relay.enable(gone["id"])
    await relay.finish(jobs[1], FAILED)
    assert (await relay.endpoints())[0]["disabled_reason"] is None


async def test_a_dead_worker_loses_its_lease(relay: Relay) -> None:
    await relay.add_endpoint("http://a.example/", ["*"])
    await relay.publish("a", {})
    [slow] = await relay.claim(5, 5, 0.05)
    assert await relay.claim(5, 5, 60) == []
    await asyncio.sleep(0.08)
    [next_] = await relay.claim(5, 5, 60)
    assert next_.delivery == slow.delivery
    assert await relay.finish(slow, FAILED) == "lost"
    assert await relay.finish(next_, Result(True, 200, "", 1)) == "delivered"


async def test_many_workers_never_share(relay: Relay) -> None:
    for number in range(4):
        await relay.add_endpoint(f"http://{number}.example/", ["*"])
    for _ in range(25):
        await relay.publish("a", {})
    taken = await asyncio.gather(*(relay.claim(10, 100, 60) for _ in range(20)))
    ids = [job.delivery for jobs in taken for job in jobs]
    assert len(ids) == len(set(ids))
    while more := await relay.claim(50, 100, 60):
        ids += [job.delivery for job in more]
    assert len(ids) == len(set(ids)) == 100


async def test_a_slow_endpoint_does_not_stop_the_others(relay: Relay) -> None:
    now = active = most = 0

    async def wait() -> Any:
        nonlocal active, most
        active += 1
        most = max(most, active)
        await asyncio.sleep(1.2)
        active -= 1
        yield http(200)

    async with receiver(lambda *_: wait()) as slow, receiver(lambda *_: http(200)) as fast:
        await relay.add_endpoint(f"http://127.0.0.1:{slow}/", ["*"])
        for _ in range(30):
            await relay.publish("a", {})
        end = await relay.add_endpoint(f"http://127.0.0.1:{fast}/", ["*"])
        for _ in range(30):
            await relay.publish("a", {})
        stop = asyncio.Event()
        task = asyncio.create_task(worker(relay, slots=20, per_endpoint=5).run(stop))
        started = time.perf_counter()
        while now < 30 and time.perf_counter() - started < 5:
            await asyncio.sleep(0.02)
            now = len(await relay.deliveries("delivered", end["id"]))
        spent = time.perf_counter() - started
        stop.set()
        await task
    assert (now, most) == (30, 5)
    assert spent < 1.2  # Before the slow endpoint has answered even once.


async def test_rotation_keeps_the_old_secret_once(relay: Relay) -> None:
    end = await relay.add_endpoint("http://a.example/", ["*"])
    second = await relay.rotate_secret(end["id"])
    await relay.publish("a", {})
    [job] = await relay.claim(1, 1, 60)
    assert job.secrets == [second, end["secret"]]
    third = await relay.rotate_secret(end["id"])
    assert (await relay._one("SELECT secrets FROM hook_endpoint", ()))["secrets"] == [third, second]


async def test_delete_old(relay: Relay) -> None:
    await relay.add_endpoint("http://a.example/", ["kept"])
    await relay.publish("kept", {})
    await relay.publish("nobody", {})
    assert await relay.delete_old(1) == 0
    assert await relay.delete_old(0) == 1
    assert len(await relay.deliveries()) == 1


async def test_api(relay: Relay) -> None:
    app = create_app(relay, TOKEN)
    auth = {"Authorization": f"Bearer {TOKEN}"}
    transport = httpx.ASGITransport(app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        assert "<title>hookrelay</title>" in (await client.get("/")).text
        for path in ("/endpoints", "/deliveries", "/deliveries/1"):
            assert (await client.get(path)).status_code == 401
        client.headers = httpx.Headers(auth)
        bad = await client.post("/endpoints", json={"url": "ftp://x"})
        assert (bad.status_code, bad.json()["detail"]) == (422, "the URL must start with https://")
        new = {"url": "https://shop.example/in", "events": ["order.*"]}
        end = (await client.post("/endpoints", json=new)).json()
        assert end["secret"].startswith("whsec_")
        listed = (await client.get("/endpoints")).json()
        assert "whsec_" not in str(listed)
        event = {"type": "order.paid", "data": {"n": 1}, "id": "evt_1"}
        assert (await client.post("/events", json=event)).json() == {"deliveries": 1}
        assert (await client.post("/events", json={"type": "A b", "data": 1})).status_code == 422
        [item] = (await client.get("/deliveries", params={"status": "pending"})).json()
        assert (await client.get(f"/deliveries/{item['id']}")).json()["attempts"] == []
        assert (await client.post(f"/deliveries/{item['id']}/replay")).status_code == 204
        assert (await client.post("/deliveries/99999/replay")).status_code == 404
        base = f"/endpoints/{end['id']}"
        assert (await client.post(f"{base}/disable")).status_code == 204
        assert (await client.post(f"{base}/enable")).status_code == 204
        assert (await client.post(f"{base}/rotate-secret")).json()["secret"] != end["secret"]
        assert (await client.post(f"{base}/replay-dead")).json() == {"replayed": 0}
    with pytest.raises(ValueError, match="16"):
        create_app(relay, "short")


def test_cli_needs_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HOOKRELAY_TOKEN", raising=False)
    assert main(["serve", "--dsn", "x"]) == 2
