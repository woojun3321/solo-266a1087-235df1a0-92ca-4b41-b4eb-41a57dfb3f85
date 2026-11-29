"""Runtime configuration from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class Settings:
    state_path: Path = Path("./data/state.json")
    dns_host: str = "0.0.0.0"
    dns_port: int = 5353
    dns_enabled: bool = True
    tick_interval: float = 0.2
    dns_log: str = "-request,-reply"
    # Optional seed configuration, applied only when the store is empty.
    domain: Optional[str] = None
    old_address: Optional[str] = None
    new_address: Optional[str] = None
    initial_ttl: Optional[int] = None

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "Settings":
        env = dict(os.environ if env is None else env)

        def get(*names: str, default: str | None = None) -> str | None:
            for name in names:
                if name in env and env[name] != "":
                    return env[name]
            return default

        initial_raw = get("INITIAL_TTL", "TTL", default=None)
        return cls(
            state_path=Path(
                get("STATE_PATH", "MIRROR_STATE_PATH", default="./data/state.json")
            ),
            dns_host=get("DNS_HOST", default="0.0.0.0"),
            dns_port=int(get("DNS_PORT", default="5353")),
            dns_enabled=get("DNS_ENABLED", default="1").lower()
            not in ("0", "false", "no", "off"),
            tick_interval=float(get("TICK_INTERVAL", default="0.2")),
            dns_log=get("DNS_LOG", default="-request,-reply"),
            domain=get("DOMAIN", "DNS_DOMAIN"),
            old_address=get("OLD_ADDRESS", "OLD_IP"),
            new_address=get("NEW_ADDRESS", "NEW_IP"),
            initial_ttl=int(initial_raw) if initial_raw is not None else None,
        )
