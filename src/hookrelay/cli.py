"""Command line: serve."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Sequence


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="hookrelay", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="start the API, the page and the worker")
    serve.add_argument("--dsn", default=os.environ.get("HOOKRELAY_DSN", ""))
    serve.add_argument("--port", type=int, default=8004)
    serve.add_argument("--no-worker", action="store_true", help="only the API and the page")
    serve.add_argument(
        "--allow-private",
        action="store_true",
        help="for development: allow http:// and internal addresses",
    )
    args = parser.parse_args(argv)
    token = os.environ.get("HOOKRELAY_TOKEN", "")
    if not args.dsn or len(token) < 16:
        print(
            "hookrelay: set HOOKRELAY_DSN and HOOKRELAY_TOKEN (16 or more characters)",
            file=sys.stderr,
        )
        return 2
    import uvicorn

    from .api import create_app
    from .relay import Relay, make_pool
    from .sending import Sender
    from .worker import Worker

    logging.basicConfig(level=logging.INFO)
    relay = Relay(make_pool(args.dsn), allow_http=args.allow_private)
    worker = None if args.no_worker else Worker(relay, Sender(allow_private=args.allow_private))
    uvicorn.run(create_app(relay, token, worker), host="127.0.0.1", port=args.port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
