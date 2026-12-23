import asyncio
import ssl
import time
from collections.abc import AsyncIterator

import pytest
import trustme

from hookrelay import BadSignature, new_secret, sign, verify
from hookrelay.sending import BadUrl, Sender, check_url, is_public

from .conftest import http, receiver


def test_known_signature() -> None:
    # The example of the Standard Webhooks specification.
    headers = sign(
        ["whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"],
        "msg_p5jXN8AQM9LWM0D4loKWxJek",
        b'{"test": 2432232314}',
        now=1614265330,
    )
    assert headers["webhook-signature"] == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="


def test_verify() -> None:
    old, new = new_secret(), new_secret()
    headers = sign([new, old], "evt_1", b"body", now=1000)
    assert verify(new, headers, b"body", now=1100) == "evt_1"
    assert verify([old], {k.title(): v for k, v in headers.items()}, b"body", now=1100) == "evt_1"
    for secret, changed, body, now in (
        (new_secret(), headers, b"body", 1100),
        (new, headers, b"Body", 1100),
        (new, headers, b"body", 1301),
        (new, headers, b"body", 699),
        (new, {**headers, "webhook-id": "evt_2"}, b"body", 1100),
        (new, {**headers, "webhook-timestamp": "1001"}, b"body", 1100),
        (new, {**headers, "webhook-timestamp": "x"}, b"body", 1100),
        (new, {**headers, "webhook-signature": "v1, v2,x é"}, b"body", 1100),
        (new, {}, b"body", 1100),
    ):
        with pytest.raises(BadSignature):
            verify(secret, changed, body, now=now)


@pytest.mark.parametrize(
    ("address", "public"),
    [
        ("93.184.216.34", True), ("2606:4700::1111", True), ("127.0.0.1", False),
        ("10.1.2.3", False), ("172.16.0.1", False), ("192.168.1.1", False),
        ("169.254.169.254", False), ("100.64.0.1", False), ("0.0.0.0", False), ("::1", False),
        ("fe80::1%eth0", False), ("fd00::1", False), ("::ffff:127.0.0.1", False),
        ("::ffff:93.184.216.34", True), ("224.0.0.1", False), ("2002:7f00:1::", False),
        ("64:ff9b::a9fe:a9fe", False), ("255.255.255.255", False),
    ],
)  # fmt: skip
def test_addresses(address: str, public: bool) -> None:
    assert is_public(address) is public


@pytest.mark.parametrize(
    "url",
    [
        "http://shop.example/x", "ftp://shop.example", "https://", "https://a:b@shop.example",
        "https://shop.example:0/", "https://shop.example:99999/", "https://shop.example/a b",
        "https://shop.example/\r\nx: y", "shop.example", "", "https://[::1",
    ],
)  # fmt: skip
def test_bad_urls(url: str) -> None:
    with pytest.raises(BadUrl):
        check_url(url)


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1/", "https://localhost/", "https://2130706433/", "https://0x7f000001/",
        "https://[::ffff:10.0.0.1]/", "https://169.254.169.254/latest/meta-data",
    ],
)  # fmt: skip
async def test_internal_addresses_are_never_called(url: str) -> None:
    result = await Sender(timeout=3).send(url, {}, b"")
    assert (result.ok, result.detail) == (False, "the host points to an internal address")


async def test_one_internal_address_among_many_is_enough() -> None:
    async def mixed(host: str, port: int) -> list[str]:
        return ["93.184.216.34", "10.0.0.1"]

    result = await Sender(resolver=mixed).send("https://shop.example/", {}, b"")
    assert "internal" in result.detail


async def test_the_name_is_looked_up_once() -> None:
    seen = []

    async def rebinding(host: str, port: int) -> list[str]:
        seen.append(host)
        return ["127.0.0.1"]

    async with receiver(lambda headers, _: http(200, headers["host"])) as port:
        sender = Sender(resolver=rebinding, allow_private=True)
        result = await sender.send(f"http://shop.example:{port}/hook", {}, b"x")
    assert (result.ok, result.detail) == (True, f"shop.example:{port}")
    assert seen == ["shop.example"]


async def test_the_certificate_must_fit_the_name() -> None:
    authority = trustme.CA()
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    authority.issue_cert("shop.example").configure_cert(server)
    client = ssl.create_default_context()
    authority.configure_trust(client)

    async def here(host: str, port: int) -> list[str]:
        return ["127.0.0.1"]

    async with receiver(lambda *_: http(200, "ok"), server) as port:
        sender = Sender(resolver=here, allow_private=True, tls=client)
        assert (await sender.send(f"https://shop.example:{port}/", {}, b"")).ok
        wrong = await sender.send(f"https://bank.example:{port}/", {}, b"")
        strict = await Sender(resolver=here, allow_private=True).send(
            f"https://shop.example:{port}/", {}, b""
        )
    assert "certificate verify failed" in wrong.detail
    assert "certificate verify failed" in strict.detail


async def test_answers() -> None:
    async def slow() -> AsyncIterator[bytes]:
        yield b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n"
        for _ in range(100):
            await asyncio.sleep(0.05)
            yield b"x"

    async def endless() -> AsyncIterator[bytes]:
        yield b"HTTP/1.1 200 OK\r\n\r\n"
        while True:
            yield b"y" * 1000

    answers = {
        "/redirect": lambda: http(302, location="http://127.0.0.1/"),
        "/later": lambda: http(503, "a\0b", retry_after="120"),
        "/date": lambda: http(429, retry_after="Wed, 21 Oct 2015 07:28:00 GMT"),
        "/slow": slow,
        "/endless": endless,
        "/broken": lambda: b"nonsense\r\n\r\n",
    }
    async with receiver(lambda h, _: answers[h[":line"].split()[1]]()) as port:
        sender = Sender(allow_private=True, timeout=0.4)

        async def get(path: str) -> tuple[bool, int | None, str, float | None]:
            r = await sender.send(f"http://127.0.0.1:{port}{path}", {}, b"")
            return r.ok, r.status, r.detail, r.retry_after

        assert await get("/redirect") == (False, 302, "", None)
        assert await get("/later") == (False, 503, "ab", 120.0)
        assert (await get("/date"))[3] == 0.0
        started = time.perf_counter()
        assert await get("/slow") == (False, None, "no complete answer in 0.4 seconds", None)
        assert time.perf_counter() - started < 1
        assert await get("/endless") == (True, 200, "y" * 2000, None)
        assert "RemoteProtocolError" in (await get("/broken"))[2]
    assert "ConnectError" in (await get("/gone"))[2]
    await sender.close()
