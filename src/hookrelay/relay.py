"""Endpoints, events and deliveries in PostgreSQL."""

from __future__ import annotations

import json
import random
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.resources import files
from typing import Any
from uuid import uuid4

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from .sending import Result, check_url
from .signing import new_secret

Row = dict[str, Any]
Pool = AsyncConnectionPool[AsyncConnection[Row]]
MINUTE, HOUR = 60, 3600
# About two and a half days in total. A receiver can be down over a weekend.
WAITS = (5, 30, 2 * MINUTE, 10 * MINUTE, HOUR, 3 * HOUR, 8 * HOUR, 24 * HOUR, 24 * HOUR)
LONGEST_WAIT = 24 * HOUR


class NotFound(LookupError):
    pass


@dataclass(frozen=True)
class Job:
    delivery: int
    lease: str
    event: str
    body: str
    url: str
    secrets: list[str]
    attempts: int


def make_pool(dsn: str, size: int = 10) -> Pool:
    return AsyncConnectionPool(
        dsn,
        connection_class=AsyncConnection[Row],
        kwargs={"row_factory": dict_row},
        min_size=1,
        max_size=size,
        open=False,
    )


def wait_before(attempt: int, asked: float | None, rng: random.Random) -> float | None:
    """Seconds until the next try after `attempt` failed tries, or None to give up.

    The random part spreads the retries. Otherwise all of them hit a receiver in the same second
    when it comes back.
    """
    if attempt > len(WAITS):
        return None
    planned = WAITS[attempt - 1] * rng.uniform(0.8, 1.2)
    return max(planned, min(asked or 0, LONGEST_WAIT))


class Relay:
    def __init__(self, pool: Pool, *, allow_http: bool = False, seed: int | None = None) -> None:
        self.pool = pool
        self.allow_http = allow_http
        self._random = random.Random(seed)

    async def create_tables(self) -> None:
        async with self.pool.connection() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext('hookrelay schema'))")
            await conn.execute(files(__package__).joinpath("schema.sql").read_bytes())

    async def _all(self, sql: str, values: Sequence[Any] = ()) -> list[Row]:
        async with self.pool.connection() as conn:
            return await (await conn.execute(sql.encode(), values)).fetchall()

    async def _one(self, sql: str, values: Sequence[Any]) -> Row:
        rows = await self._all(sql, values)
        if not rows:
            raise NotFound("there is no such entry")
        return rows[0]

    async def add_endpoint(self, url: str, events: Sequence[str]) -> Row:
        """`events` are names such as order.paid, order.* or *. The secret is shown only here."""
        check_url(url, self.allow_http)
        return await self._one(
            "INSERT INTO hook_endpoint (id, url, events, secrets) VALUES (%s, %s, %s, %s)"
            " RETURNING id, url, events, secrets[1] AS secret",
            (f"ep_{uuid4().hex}", url, list(events), [new_secret()]),
        )

    async def endpoints(self) -> list[Row]:
        return await self._all(
            "SELECT e.id, e.url, e.events, e.failing_since, e.disabled_reason, c.* FROM"
            " hook_endpoint e CROSS JOIN LATERAL ("
            "   SELECT count(*) FILTER (WHERE status = 'pending') AS pending,"
            "     count(*) FILTER (WHERE status = 'delivered') AS delivered,"
            "     count(*) FILTER (WHERE status = 'dead') AS dead"
            "   FROM hook_delivery d WHERE d.endpoint_id = e.id) c ORDER BY e.created_at, e.id"
        )

    async def enable(self, endpoint: str) -> None:
        await self._one(
            "UPDATE hook_endpoint SET disabled_reason = NULL, failing_since = NULL WHERE id = %s"
            " RETURNING id",
            (endpoint,),
        )

    async def disable(self, endpoint: str, reason: str) -> None:
        await self._one(
            "UPDATE hook_endpoint SET disabled_reason = %s WHERE id = %s RETURNING id",
            (reason, endpoint),
        )

    async def rotate_secret(self, endpoint: str) -> str:
        """Add a new secret. The one before stays valid until the next rotation."""
        secret = new_secret()
        await self._one(
            "UPDATE hook_endpoint SET secrets = ARRAY[%s, secrets[1]] WHERE id = %s RETURNING id",
            (secret, endpoint),
        )
        return secret

    async def publish(
        self,
        type: str,
        data: Any,
        id: str | None = None,
        conn: AsyncConnection[Any] | None = None,
    ) -> int:
        """Store an event and one delivery for each endpoint that wants it. Returns their number.

        Give your own `id` to make a repeated call harmless. Give your own `conn` to publish in the
        same transaction as your change: then the event exists only if the change does.
        """
        if conn is None:
            async with self.pool.connection() as own:
                return await self.publish(type, data, id, own)
        id = id or f"evt_{uuid4().hex}"
        # The text is stored, not the object: the signature needs the same bytes on every retry.
        body = json.dumps({"type": type, "data": data}, separators=(",", ":"))
        cursor = await conn.execute(
            """
            WITH event AS (
                INSERT INTO hook_event (id, type, body) VALUES (%(id)s, %(type)s, %(body)s)
                ON CONFLICT (id) DO NOTHING RETURNING id, type)
            INSERT INTO hook_delivery (event_id, endpoint_id)
            SELECT event.id, e.id FROM event, hook_endpoint e
            WHERE EXISTS (
                SELECT 1 FROM unnest(e.events) AS wanted
                WHERE wanted IN ('*', event.type)
                   OR (right(wanted, 2) = '.*' AND starts_with(event.type, left(wanted, -1))))
            """,
            {"id": id, "type": type, "body": body},
        )
        return cursor.rowcount

    async def claim(self, limit: int, per_endpoint: int, lease_seconds: float) -> list[Job]:
        """Take due deliveries. One slow endpoint gets at most `per_endpoint` places at a time."""
        lease = uuid4().hex
        rows = await self._all(
            """
            WITH busy AS (
                SELECT endpoint_id, count(*) AS n FROM hook_delivery
                WHERE status = 'pending' AND leased_until > now() GROUP BY endpoint_id),
            due AS (
                SELECT d.id FROM hook_endpoint e
                LEFT JOIN busy ON busy.endpoint_id = e.id
                CROSS JOIN LATERAL (
                    SELECT id, next_at FROM hook_delivery
                    WHERE endpoint_id = e.id AND status = 'pending' AND next_at <= now()
                      AND (leased_until IS NULL OR leased_until <= now())
                    ORDER BY next_at
                    LIMIT greatest(0, %s - coalesce(busy.n, 0))) d
                WHERE e.disabled_reason IS NULL
                ORDER BY d.next_at LIMIT %s),
            locked AS (
                SELECT id FROM hook_delivery WHERE id IN (SELECT id FROM due)
                  AND status = 'pending' AND (leased_until IS NULL OR leased_until <= now())
                FOR UPDATE SKIP LOCKED)
            UPDATE hook_delivery d
            SET leased_until = now() + make_interval(secs => %s), lease = %s
            FROM locked, hook_endpoint e, hook_event v
            WHERE d.id = locked.id AND e.id = d.endpoint_id AND v.id = d.event_id
            RETURNING d.id AS delivery, d.lease, v.id AS event, v.body, e.url, e.secrets, d.attempts
            """,
            (per_endpoint, limit, lease_seconds, lease),
        )
        return [Job(**row) for row in rows]

    async def finish(self, job: Job, result: Result, give_up_after_days: float = 5) -> str:
        """Write down what happened. Returns the new status."""
        attempts = job.attempts + 1
        wait = None if result.ok else wait_before(attempts, result.retry_after, self._random)
        status = "delivered" if result.ok else "dead" if wait is None else "pending"
        async with self.pool.connection() as conn:
            # The lease must still be ours. Otherwise another worker has this delivery now.
            cursor = await conn.execute(
                "UPDATE hook_delivery SET status = %s, attempts = %s, leased_until = NULL,"
                " lease = NULL, next_at = now() + make_interval(secs => %s)"
                " WHERE id = %s AND lease = %s RETURNING endpoint_id",
                (status, attempts, wait or 0, job.delivery, job.lease),
            )
            row = await cursor.fetchone()
            await conn.execute(
                "INSERT INTO hook_attempt (delivery_id, ok, status, detail, milliseconds)"
                " VALUES (%s, %s, %s, %s, %s)",
                (job.delivery, result.ok, result.status, result.detail, result.milliseconds),
            )
            if row is None:
                return "lost"
            if result.ok:
                await conn.execute(
                    "UPDATE hook_endpoint SET failing_since = NULL"
                    " WHERE id = %s AND failing_since IS NOT NULL",
                    (row["endpoint_id"],),
                )
            else:
                await conn.execute(
                    "UPDATE hook_endpoint SET failing_since = coalesce(failing_since, now()),"
                    " disabled_reason = coalesce(disabled_reason, CASE"
                    "   WHEN %s = 410 THEN 'the receiver answered 410 Gone'"
                    "   WHEN failing_since < now() - make_interval(secs => %s)"
                    "   THEN 'every delivery failed for days' END) WHERE id = %s",
                    (result.status or 0, give_up_after_days * 86400, row["endpoint_id"]),
                )
        return status

    async def deliveries(
        self, status: str | None = None, endpoint: str | None = None, before: int | None = None
    ) -> list[Row]:
        return await self._all(
            "SELECT d.id, d.status, d.attempts, d.next_at, v.id AS event, v.type, v.created_at,"
            " e.url, e.disabled_reason FROM hook_delivery d JOIN hook_event v ON v.id = d.event_id"
            " JOIN hook_endpoint e ON e.id = d.endpoint_id"
            " WHERE (%s::text IS NULL OR d.status = %s) AND (%s::text IS NULL OR e.id = %s)"
            " AND (%s::bigint IS NULL OR d.id < %s) ORDER BY d.id DESC LIMIT 50",
            (status, status, endpoint, endpoint, before, before),
        )

    async def delivery(self, id: int) -> Row:
        found = await self._one(
            "SELECT d.id, d.status, v.body FROM hook_delivery d"
            " JOIN hook_event v ON v.id = d.event_id WHERE d.id = %s",
            (id,),
        )
        found["attempts"] = await self._all(
            "SELECT at, ok, status, detail, milliseconds FROM hook_attempt"
            " WHERE delivery_id = %s ORDER BY at",
            (id,),
        )
        return found

    async def replay(self, id: int) -> None:
        """Send it again now, with a full set of retries."""
        await self._one(
            "UPDATE hook_delivery SET status = 'pending', attempts = 0, next_at = now(),"
            " leased_until = NULL, lease = NULL WHERE id = %s RETURNING id",
            (id,),
        )

    async def replay_dead(self, endpoint: str) -> int:
        rows = await self._all(
            "UPDATE hook_delivery SET status = 'pending', attempts = 0, next_at = now()"
            " WHERE endpoint_id = %s AND status = 'dead' RETURNING id",
            (endpoint,),
        )
        return len(rows)

    async def delete_old(self, days: float) -> int:
        """Remove events that are older and have nothing left to deliver."""
        rows = await self._all(
            "DELETE FROM hook_event v WHERE created_at < now() - make_interval(secs => %s)"
            " AND NOT EXISTS (SELECT 1 FROM hook_delivery d"
            "   WHERE d.event_id = v.id AND d.status = 'pending') RETURNING id",
            (days * 86400,),
        )
        return len(rows)
