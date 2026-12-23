"""The HTTP API and the web page."""

from __future__ import annotations

import asyncio
import hmac
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from importlib.resources import files
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from .relay import NotFound, Relay
from .sending import BadUrl
from .worker import Worker

EventName = Annotated[str, Field(pattern=r"^[a-z0-9_]+(\.[a-z0-9_]+)*$", max_length=100)]
Wanted = Annotated[str, Field(pattern=r"^(\*|[a-z0-9_]+(\.[a-z0-9_]+)*(\.\*)?)$", max_length=100)]


class NewEndpoint(BaseModel):
    url: str = Field(max_length=2000)
    events: list[Wanted] = Field(default=["*"], min_length=1, max_length=50)


class NewEvent(BaseModel):
    type: EventName
    data: Any
    id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,100}$")


def create_app(relay: Relay, token: str, worker: Worker | None = None) -> FastAPI:
    if len(token) < 16:
        raise ValueError("the API token needs at least 16 characters")

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await relay.pool.open()
        await relay.create_tables()
        stop = asyncio.Event()
        task = asyncio.create_task(worker.run(stop)) if worker else None
        yield
        stop.set()
        if task:
            await task
        await relay.pool.close()

    def signed_in(authorization: Annotated[str, Header()] = "") -> None:
        if not hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode()):
            raise HTTPException(401, "wrong or missing token")

    app = FastAPI(title="hookrelay", lifespan=lifespan)
    secured = [Depends(signed_in)]

    @app.exception_handler(NotFound)
    async def not_found(_: Request, error: NotFound) -> JSONResponse:
        return JSONResponse({"detail": str(error)}, 404)

    @app.exception_handler(BadUrl)
    async def bad_url(_: Request, error: BadUrl) -> JSONResponse:
        return JSONResponse({"detail": str(error)}, 422)

    @app.get("/", response_class=HTMLResponse)
    def page() -> str:
        return files(__package__).joinpath("web/index.html").read_text("utf-8")

    @app.post("/endpoints", status_code=201, dependencies=secured)
    async def add_endpoint(new: NewEndpoint) -> dict[str, Any]:
        return await relay.add_endpoint(new.url, new.events)

    @app.get("/endpoints", dependencies=secured)
    async def endpoints() -> list[dict[str, Any]]:
        return await relay.endpoints()

    @app.post("/endpoints/{id}/enable", status_code=204, dependencies=secured)
    async def enable(id: str) -> None:
        await relay.enable(id)

    @app.post("/endpoints/{id}/disable", status_code=204, dependencies=secured)
    async def disable(id: str) -> None:
        await relay.disable(id, "switched off by hand")

    @app.post("/endpoints/{id}/rotate-secret", dependencies=secured)
    async def rotate(id: str) -> dict[str, str]:
        return {"secret": await relay.rotate_secret(id)}

    @app.post("/endpoints/{id}/replay-dead", dependencies=secured)
    async def replay_dead(id: str) -> dict[str, int]:
        return {"replayed": await relay.replay_dead(id)}

    @app.post("/events", status_code=202, dependencies=secured)
    async def publish(new: NewEvent) -> dict[str, int]:
        return {"deliveries": await relay.publish(new.type, new.data, new.id)}

    @app.get("/deliveries", dependencies=secured)
    async def deliveries(
        status: Literal["pending", "delivered", "dead"] | None = None,
        endpoint: str | None = None,
        before: int | None = None,
    ) -> list[dict[str, Any]]:
        return await relay.deliveries(status, endpoint, before)

    @app.get("/deliveries/{id}", dependencies=secured)
    async def delivery(id: int) -> dict[str, Any]:
        return await relay.delivery(id)

    @app.post("/deliveries/{id}/replay", status_code=204, dependencies=secured)
    async def replay(id: int) -> None:
        await relay.replay(id)

    return app
