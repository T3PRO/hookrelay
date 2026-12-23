import asyncio
import os
import ssl
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest
from psycopg.conninfo import make_conninfo

from hookrelay.relay import Relay, make_pool

DSN = os.environ.get("HOOKRELAY_TEST_DSN", "")


@pytest.fixture
async def relay() -> AsyncIterator[Relay]:
    """Each test has a schema of its own, which is dropped afterwards."""
    if not DSN:
        pytest.skip("set HOOKRELAY_TEST_DSN")
    schema = f"hook_{uuid4().hex[:10]}"
    pool = make_pool(make_conninfo(DSN, options=f"-c search_path={schema}"))
    await pool.open()
    async with pool.connection() as conn:
        await conn.execute(f"CREATE SCHEMA {schema}")
    made = Relay(pool, allow_http=True, seed=1)
    await made.create_tables()
    yield made
    async with pool.connection() as conn:
        await conn.execute(f"DROP SCHEMA {schema} CASCADE")
    await pool.close()


Reply = Callable[[dict[str, str], bytes], Any]


@asynccontextmanager
async def receiver(reply: Reply, tls: ssl.SSLContext | None = None) -> AsyncIterator[int]:
    """A tiny HTTP server. `reply` returns raw bytes, or an async iterator of them."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            lines = (await reader.readuntil(b"\r\n\r\n")).decode().split("\r\n")
            headers = dict(line.lower().split(": ", 1) for line in lines[1:] if line)
            given = dict(line.split(": ", 1) for line in lines[1:] if line)
            body = await reader.readexactly(int(headers.get("content-length", 0)))
            answer = reply({k.lower(): v for k, v in given.items()} | {":line": lines[0]}, body)
            if isinstance(answer, bytes):
                writer.write(answer)
            else:
                async for part in answer:
                    writer.write(part)
                    await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0, ssl=tls)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()


def http(status: int, body: str = "", **headers: str) -> bytes:
    lines = [f"HTTP/1.1 {status} X", f"content-length: {len(body.encode())}"]
    lines += [f"{name.replace('_', '-')}: {value}" for name, value in headers.items()]
    return "\r\n".join([*lines, "", body]).encode()
