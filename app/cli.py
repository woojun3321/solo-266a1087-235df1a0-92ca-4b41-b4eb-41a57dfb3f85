"""Small operator CLI for the switchover API.

Usage::

    python -m app.cli configure mirror.corp.internal 10.0.0.10 3600 --new 10.0.0.20
    python -m app.cli lower 30
    python -m app.cli switch
    python -m app.cli expiry

The base URL defaults to ``http://127.0.0.1:8080`` and can be overridden with
``--url`` or ``MIRROR_API_URL``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request


def _call(method: str, path: str, payload: dict | None = None) -> dict:
    base = os.environ.get("MIRROR_API_URL", "http://127.0.0.1:8080").rstrip("/")
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        base + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            body = response.read()
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")
        raise SystemExit(f"{exc.code}: {detail}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="app.cli", description=__doc__)
    parser.add_argument("--url", help="API base URL (default http://127.0.0.1:8080)")
    sub = parser.add_subparsers(dest="command", required=True)

    configure = sub.add_parser("configure")
    configure.add_argument("domain")
    configure.add_argument("old_address")
    configure.add_argument("ttl", type=int)
    configure.add_argument("--new", dest="new_address")
    configure.add_argument("--new-ttl", dest="new_ttl", type=int)

    lower = sub.add_parser("lower")
    lower.add_argument("ttl", type=int)

    switch = sub.add_parser("switch")
    switch.add_argument("--new", dest="new_address")
    switch.add_argument("--new-ttl", dest="new_ttl", type=int)
    switch.add_argument("--delay", dest="delay", type=float, default=0.0)

    sub.add_parser("status")
    sub.add_parser("expiry")
    sub.add_parser("resolve")

    args = parser.parse_args(argv)
    if args.url:
        os.environ["MIRROR_API_URL"] = args.url

    if args.command == "configure":
        payload = {
            "domain": args.domain,
            "old_address": args.old_address,
            "ttl": args.ttl,
            "new_address": args.new_address,
            "new_ttl": args.new_ttl,
        }
        result = _call("POST", "/configure", payload)
    elif args.command == "lower":
        result = _call("POST", "/ttl/lower", {"ttl": args.ttl})
    elif args.command == "switch":
        result = _call(
            "POST",
            "/switch",
            {
                "new_address": args.new_address,
                "new_ttl": args.new_ttl,
                "delay_seconds": args.delay,
            },
        )
    elif args.command == "status":
        result = _call("GET", "/status")
    elif args.command == "expiry":
        result = _call("GET", "/expiry")
    else:
        result = _call("GET", "/resolve")

    json.dump(result, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
