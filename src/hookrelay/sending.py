"""One HTTP request to an address that a stranger has chosen.

Without care, a customer could register http://169.254.169.254/ and read the cloud credentials of
the server. So the name is resolved here, every address is checked, and the connection goes to
exactly that address. A second lookup could give another answer (DNS rebinding).
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import ssl
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit

import httpx

Resolver = Callable[[str, int], Awaitable[list[str]]]
RESPONSE_LIMIT = 2_000


class BadUrl(ValueError):
    """hookrelay will not send anything to this URL."""


@dataclass(frozen=True)
class Result:
    ok: bool
    status: int | None
    detail: str
    milliseconds: int
    retry_after: float | None = None


async def resolve(host: str, port: int) -> list[str]:
    loop = asyncio.get_running_loop()
    found = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(str(address[4][0]) for address in found))


def is_public(address: str) -> bool:
    ip = ipaddress.ip_address(address.partition("%")[0])
    inner = getattr(ip, "ipv4_mapped", None) or getattr(ip, "sixtofour", None)
    if inner is not None:
        ip = inner
    if ip in ipaddress.ip_network("64:ff9b::/96"):  # IPv4 addresses inside IPv6
        ip = ipaddress.ip_address(int(ip) & 0xFFFFFFFF)
    return ip.is_global and not ip.is_multicast


def check_url(url: str, allow_http: bool = False) -> str:
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as error:
        raise BadUrl("this is not a valid URL") from error
    if parts.scheme != "https" and not (allow_http and parts.scheme == "http"):
        raise BadUrl("the URL must start with https://")
    if not parts.hostname or port == 0:
        raise BadUrl("the URL has no valid host")
    if parts.username is not None or parts.password is not None:
        raise BadUrl("a user name or password in the URL is not allowed")
    if any(c.isspace() or ord(c) < 32 for c in url):
        raise BadUrl("the URL has a space or a control character")
    return url


class Sender:
    def __init__(
        self,
        *,
        timeout: float = 10,
        allow_private: bool = False,
        resolver: Resolver = resolve,
        tls: ssl.SSLContext | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.timeout = timeout
        self.allow_private = allow_private
        self._resolve = resolver
        # No environment: a proxy setting would skip the address check.
        self._http = httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=False,
            trust_env=False,
            verify=tls or ssl.create_default_context(),
            transport=transport,
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=0),
        )

    async def close(self) -> None:
        await self._http.aclose()

    async def send(self, url: str, headers: dict[str, str], body: bytes) -> Result:
        started = time.perf_counter()

        def result(ok: bool, status: int | None, detail: str, wait: float | None = None) -> Result:
            spent = round((time.perf_counter() - started) * 1000)
            # PostgreSQL text cannot hold a zero byte.
            return Result(ok, status, detail.replace("\0", "")[:RESPONSE_LIMIT], spent, wait)

        try:
            # The limit is for everything together. A receiver that sends one byte each second
            # would never reach a limit for a single read.
            async with asyncio.timeout(self.timeout):
                response, text = await self._post(url, headers, body)
        except TimeoutError:
            return result(False, None, f"no complete answer in {self.timeout:g} seconds")
        except BadUrl as error:
            return result(False, None, str(error))
        except (httpx.HTTPError, OSError) as error:
            return result(False, None, f"{type(error).__name__}: {error}")
        ok = response.is_success
        return result(ok, response.status_code, text, None if ok else _retry_after(response))

    async def _post(
        self, url: str, headers: dict[str, str], body: bytes
    ) -> tuple[httpx.Response, str]:
        target = httpx.URL(check_url(url, allow_http=self.allow_private))
        port = target.port or (443 if target.scheme == "https" else 80)
        addresses = await self._resolve(target.host, port)
        if not addresses:
            raise BadUrl("the host has no address")
        if not self.allow_private and not all(map(is_public, addresses)):
            raise BadUrl("the host points to an internal address")
        request = self._http.build_request(
            "POST",
            target.copy_with(host=addresses[0]),
            headers={**headers, "host": target.netloc.decode()},
            content=body,
            # The certificate must still belong to the name, not to the address.
            extensions={"sni_hostname": target.host},
        )
        response = await self._http.send(request, stream=True)
        try:
            text = bytearray()
            async for part in response.aiter_raw():
                text += part
                if len(text) >= RESPONSE_LIMIT:
                    break
        finally:
            await response.aclose()
        return response, bytes(text[:RESPONSE_LIMIT]).decode("utf-8", "replace")


def _retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("retry-after", "").strip()
    if value.isascii() and value.isdigit():
        return float(value[:9])
    try:
        return max(0.0, parsedate_to_datetime(value).timestamp() - time.time())
    except (ValueError, TypeError):
        return None
