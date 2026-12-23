"""Takes due deliveries and sends them, many at the same time."""

from __future__ import annotations

import asyncio
import logging

import psycopg

from .relay import Job, Relay
from .sending import Sender
from .signing import sign

log = logging.getLogger("hookrelay")


class Worker:
    def __init__(
        self,
        relay: Relay,
        sender: Sender,
        *,
        slots: int = 50,
        per_endpoint: int = 5,
        poll_seconds: float = 0.5,
    ) -> None:
        self.relay = relay
        self.sender = sender
        self.slots = slots
        self.per_endpoint = per_endpoint
        self.poll_seconds = poll_seconds
        # If the process dies, others may take its deliveries after this time.
        self.lease_seconds = sender.timeout + 30
        self._running: set[asyncio.Task[None]] = set()

    async def run(self, stop: asyncio.Event) -> None:
        """Work until `stop` is set, then finish the requests that are under way."""
        while not stop.is_set():
            try:
                taken = await self._take()
            except psycopg.OperationalError as error:
                log.warning("the database is not available: %s", type(error).__name__)
                taken = 0
            if not taken:
                waits = [asyncio.create_task(stop.wait()), *self._running]
                await asyncio.wait(
                    waits, timeout=self.poll_seconds, return_when=asyncio.FIRST_COMPLETED
                )
                waits[0].cancel()
        await asyncio.gather(*self._running, return_exceptions=True)

    async def drain(self) -> None:
        """Send everything that is due now, then return."""
        while await self._take() or self._running:
            if self._running:
                await asyncio.wait(self._running, return_when=asyncio.FIRST_COMPLETED)

    async def _take(self) -> int:
        free = self.slots - len(self._running)
        if free <= 0:
            return 0
        jobs = await self.relay.claim(free, self.per_endpoint, self.lease_seconds)
        for job in jobs:
            task = asyncio.create_task(self._deliver(job))
            self._running.add(task)
            task.add_done_callback(self._running.discard)
        return len(jobs)

    async def _deliver(self, job: Job) -> None:
        body = job.body.encode()
        headers = {
            "content-type": "application/json",
            "user-agent": "hookrelay",
            **sign(job.secrets, job.event, body),
        }
        result = await self.sender.send(job.url, headers, body)
        try:
            status = await self.relay.finish(job, result)
        except psycopg.Error:
            # The lease ends by itself, and the delivery is sent again.
            log.exception("could not save the result of delivery %s", job.delivery)
            return
        log.info("delivery %s to %s: %s", job.delivery, job.url, status)
