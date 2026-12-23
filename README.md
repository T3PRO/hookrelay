# hookrelay

Sends webhooks for your application: signed, repeated until they arrive, and safe to point at an
address that a customer typed in.

![Endpoints and deliveries](docs/deliveries.png)

Sending a webhook looks like one line of code. Then a receiver is down for a night, another one
needs 30 seconds for each answer, and a third one is `http://169.254.169.254/`.

## Start

It needs PostgreSQL and nothing else.

```bash
docker run --rm -d -p 55432:5432 -e POSTGRES_PASSWORD=dev postgres:17-alpine
export HOOKRELAY_DSN=postgresql://postgres:dev@localhost:55432/postgres
export HOOKRELAY_TOKEN=$(openssl rand -hex 16)
uv sync
uv run hookrelay serve --allow-private      # http://127.0.0.1:8004, --allow-private is for trying it
```

```bash
H="Authorization: Bearer $HOOKRELAY_TOKEN"; J="Content-Type: application/json"
curl localhost:8004/endpoints -H "$H" -H "$J" \
  -d '{"url": "http://127.0.0.1:9000/hooks", "events": ["order.*"]}'     # shows the secret once
uv run python examples/receiver.py whsec_...                              # in another terminal
curl localhost:8004/events -H "$H" -H "$J" -d '{"type": "order.paid", "data": {"order": 1042}}'
```

From Python, an event can be part of your own transaction. Then it exists only if the order does:

```python
async with pool.connection() as conn:
    await conn.execute("INSERT INTO orders ...")
    await relay.publish("order.paid", {"order": 1042}, conn=conn)
```

## Receive

The signature follows [Standard Webhooks](https://www.standardwebhooks.com), so receivers in other
languages can use an existing library. In Python:

```python
from hookrelay import verify

id = verify(secret, request.headers, body)     # raises BadSignature
```

A message can arrive twice, for example when the receiver answers but the answer is lost. The id
stays the same, so remember it and skip a repeated one.

## How it behaves

| Situation | What happens |
|---|---|
| No answer, or an error | Up to 10 tries over about two and a half days, with growing and slightly random waits. `Retry-After` is respected. |
| All tries failed | The delivery is `dead`. Replay it with one click, or all of an endpoint. |
| The receiver says `410 Gone` | The endpoint is switched off |
| Every delivery failed for 5 days | The endpoint is switched off, and waiting deliveries are kept |
| One endpoint is slow | It gets at most 5 requests at a time. A test shows that others are not delayed. |
| hookrelay is killed | Another worker takes the delivery when the lease ends |
| A secret must be changed | Messages carry the new and the old signature until the next change |

## Calling an address that a stranger chose

This is the risky part: the server could be tricked into calling itself or the cloud metadata
service (SSRF).

- The name is resolved, and **every** address must be public. This covers forms such as
  `https://2130706433/`, IPv4 inside IPv6, and link-local addresses.
- The connection goes to the address that was checked. A second lookup could return another one
  (DNS rebinding). The TLS certificate must still belong to the name.
- Redirects are not followed, and proxy settings from the environment are ignored.
- 10 seconds for the whole request, also for a receiver that sends one byte per second. Only the
  first 2,000 bytes of an answer are read.

The tests use real servers and real certificates for this, not mocks.

## Limits

- Order is not guaranteed. A retry can arrive after a newer event.
- The limit of 5 requests is counted before a worker takes new work. With several workers it can be
  exceeded for a moment.
- Secrets are stored in the database as they are, because they are needed for signing. Protect the
  database and its backups.
- One API token for everything. There are no user accounts.

## Development

```bash
HOOKRELAY_TEST_DSN=postgresql://postgres:dev@localhost:55432/postgres uv run pytest
```

55 tests, 93% line coverage, `mypy --strict`. MIT license.
