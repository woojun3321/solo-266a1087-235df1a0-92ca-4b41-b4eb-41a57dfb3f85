"""FastAPI application and lifecycle wiring.

Endpoints
---------
``POST /configure``   publish domain, old/new address and the initial TTL
``POST /ttl/lower``   lower the TTL of old-address answers
``POST /switch``      perform the (single) address switch
``GET  /status``      current phase, TTL tiers and provisional expiry
``GET  /expiry``      when the old address is guaranteed out of DNS caches
``GET  /resolve``     convenience: what the UDP responder would answer now
``GET  /health``      liveness

The same process also runs the UDP responder on ``DNS_PORT`` (default 5353).
"""

from __future__ import annotations

import ipaddress
import logging
import threading
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field, field_validator

from .config import Settings
from .dns import DnsResponder, answer_of, normalise_name
from .storage import (
    MAX_TTL,
    ConflictError,
    ConfigError,
    StorageError,
    Store,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("mirror-switch")


# --------------------------------------------------------------------------- #
# Request models
# --------------------------------------------------------------------------- #
def _ipv4(value: str) -> str:
    try:
        return str(ipaddress.IPv4Address(str(value).strip()))
    except ValueError as exc:
        raise ValueError("must be a valid IPv4 address") from exc


class ConfigureRequest(BaseModel):
    domain: str = Field(..., description="FQDN the mirror is published under")
    old_address: str = Field(..., description="address currently published")
    ttl: int = Field(..., ge=0, le=MAX_TTL, description="initial TTL, seconds")
    new_address: Optional[str] = Field(
        None, description="address to switch to; may be set at switch time"
    )
    new_ttl: Optional[int] = Field(
        None, ge=0, le=MAX_TTL, description="TTL used for the new address"
    )

    @field_validator("domain")
    @classmethod
    def _domain(cls, value: str) -> str:
        return normalise_name(value)

    @field_validator("old_address")
    @classmethod
    def _old(cls, value: str) -> str:
        return _ipv4(value)

    @field_validator("new_address")
    @classmethod
    def _new(cls, value):
        return None if value is None else _ipv4(value)


class TtlRequest(BaseModel):
    ttl: int = Field(..., ge=0, le=MAX_TTL)


class NewTtlRequest(BaseModel):
    ttl: int = Field(..., ge=0, le=MAX_TTL)


class SwitchRequest(BaseModel):
    new_address: Optional[str] = Field(
        None, description="override/new address to switch to"
    )
    new_ttl: Optional[int] = Field(None, ge=0, le=MAX_TTL)
    delay_seconds: float = Field(
        0.0,
        ge=0.0,
        description="keep answering from the old configuration for this long",
    )

    @field_validator("new_address")
    @classmethod
    def _new(cls, value):
        return None if value is None else _ipv4(value)


# --------------------------------------------------------------------------- #
# Application factory
# --------------------------------------------------------------------------- #
def create_app(
    settings: Optional[Settings] = None, store: Optional[Store] = None
) -> FastAPI:
    settings = settings or Settings.from_env()
    if store is None:
        store = Store(settings.state_path)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.store = store
        app.state.settings = settings

        # Seed from the environment only when the store is still empty.
        snapshot = store.snapshot()
        if not snapshot.domain and settings.domain and settings.old_address:
            try:
                store.configure(
                    domain=normalise_name(settings.domain),
                    old_address=_ipv4(settings.old_address),
                    ttl=settings.initial_ttl
                    if settings.initial_ttl is not None
                    else 3600,
                    new_address=_ipv4(settings.new_address)
                    if settings.new_address
                    else None,
                )
            except (ConfigError, ValueError, StorageError) as exc:
                log.warning("ignoring seed configuration: %s", exc)

        stop = threading.Event()
        ticker = threading.Thread(
            target=_tick_loop,
            args=(store, stop, settings.tick_interval),
            name="switch-ticker",
            daemon=True,
        )
        ticker.start()

        responder = None
        if settings.dns_enabled:
            responder = DnsResponder(
                store, settings.dns_host, settings.dns_port, log=settings.dns_log
            )
            responder.start()
        app.state.responder = responder
        app.state.dns_port = (
            responder.actual_port
            if responder is not None
            else settings.dns_port
        )
        try:
            yield
        finally:
            stop.set()
            ticker.join(timeout=2)
            if responder is not None:
                responder.stop()
            # Final best-effort flush of any unsaved statistics, then stop the
            # background writer.  Never inline disk I/O here for long.
            try:
                store.flush(durable=False)
            except Exception:
                log.exception("final state flush failed")
            store.close()

    app = FastAPI(
        title="Mirror DNS switchover",
        version="1.0.0",
        description=(
            "Lower the published TTL of an internal mirror, flip its address, "
            "and query the latest instant at which the old address can still "
            "be handed out from downstream DNS caches.  The same process "
            "answers the domain over UDP (dnslib)."
        ),
        lifespan=lifespan,
    )

    @app.exception_handler(ConfigError)
    async def _config_error(request: Request, exc: ConfigError):
        status = 409 if isinstance(exc, ConflictError) else 422
        return JSONResponse(status_code=status, content={"detail": str(exc)})

    @app.exception_handler(StorageError)
    async def _storage_error(request: Request, exc: StorageError):
        return JSONResponse(status_code=500, content={"detail": str(exc)})

    @app.exception_handler(ValueError)
    async def _value_error(request: Request, exc: ValueError):
        return JSONResponse(status_code=422, content={"detail": str(exc)})

    # -- meta ------------------------------------------------------------ #
    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/status")
    def status():
        payload = store.status()
        payload["dns"] = {
            "enabled": settings.dns_enabled,
            "host": settings.dns_host,
            "port": app.state.dns_port,
        }
        return payload

    # -- operations ------------------------------------------------------ #
    @app.post("/configure", status_code=201)
    def configure(body: ConfigureRequest):
        return store.configure(
            domain=body.domain,
            old_address=body.old_address,
            ttl=body.ttl,
            new_address=body.new_address,
            new_ttl=body.new_ttl,
        )

    @app.post("/ttl/lower")
    def lower_ttl(body: TtlRequest):
        return store.lower_ttl(body.ttl)

    @app.post("/ttl/new")
    def new_ttl(body: NewTtlRequest):
        """Set the TTL that answers carrying the new address use."""
        return store.update_new_ttl(body.ttl)

    @app.post("/switch")
    def switch(body: SwitchRequest):
        return store.switch(
            new_address=body.new_address,
            new_ttl=body.new_ttl,
            delay_seconds=body.delay_seconds,
        )

    @app.get("/expiry")
    def expiry():
        return store.expiry()

    @app.get("/resolve")
    def resolve():
        """What the UDP responder would return right now (no bookkeeping)."""
        domain = store.domain
        if not domain:
            return JSONResponse(
                status_code=503, content={"detail": "not configured"}
            )
        responder = app.state.responder
        if responder is None:
            return JSONResponse(
                status_code=503, content={"detail": "DNS responder disabled"}
            )
        reply = responder.query(domain)
        found = answer_of(reply)
        return {
            "domain": domain,
            "address": found[0] if found else None,
            "ttl": found[1] if found else None,
            "rcode": RCODE_NAME(reply),
        }

    @app.post("/tick")
    def tick():
        store.tick()
        return store.status()

    @app.post("/reset", status_code=204)
    def reset():
        """Lab use only: forget configuration and timing history."""
        store.reset()
        return Response(status_code=204)

    return app


def RCODE_NAME(reply):
    if reply is None:
        return "TIMEOUT"
    from dnslib import RCODE

    return RCODE.get(reply.header.rcode, str(reply.header.rcode))


def _tick_loop(store: Store, stop: threading.Event, interval: float) -> None:
    while not stop.wait(max(0.01, interval)):
        try:
            store.tick()
        except Exception:  # never let the maintenance loop die
            log.exception("state maintenance failed")


def app_factory() -> FastAPI:
    """``uvicorn app.main:app_factory --factory`` entry point."""
    return create_app()


app = create_app()


__all__ = ["app", "app_factory", "create_app", "Settings", "Store"]
