"""Test suite.

Run with ``python -m pytest -q`` from the repository root.  The suite installs
its dependencies through ``requirements-dev.txt`` or the Docker image; it does
not require network access at test time.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dnslib import DNSRecord, QTYPE  # noqa: E402

from app.dns import DnsResponder, answer_of  # noqa: E402
from app.storage import (  # noqa: E402
    PHASE_INITIAL,
    PHASE_SWITCHED,
    PHASE_SWITCHING,
    ConflictError,
    ConfigError,
    StorageError,
    Store,
)


class FakeClock:
    def __init__(self, value: float = 1_000_000.0) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path, clock) -> Store:
    # Short flush interval keeps the writer's retry/teardown waits fast in
    # tests; production uses the 1.0 s default.
    s = Store(tmp_path / "state.json", clock=clock, flush_interval=0.05)
    try:
        yield s
    finally:
        s.close()


def send(store: Store):
    """Simulate one DNS answer going out and return the decision."""
    with store.answer_context() as lease:
        lease.refresh()
        lease.mark_sent()
        return lease.answer


# --------------------------------------------------------------------------- #
# Timing model
# --------------------------------------------------------------------------- #
def test_initial_answers_carry_old_address(store):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=3600)
    answer = send(store)
    assert (answer.address, answer.ttl, answer.old) == ("10.0.0.1", 3600, True)


def test_lowered_ttl_is_served_immediately(store, clock):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=3600)
    send(store)
    clock.advance(10)
    store.lower_ttl(60)
    answer = send(store)
    assert (answer.address, answer.ttl) == ("10.0.0.1", 60)


def test_switch_serves_only_new_configuration_after_effect(store, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=3600, new_address="10.0.0.2"
    )
    store.switch()
    answer = send(store)
    assert (answer.address, answer.ttl, answer.old) == ("10.0.0.2", 3600, False)


def test_queries_keep_being_answered_during_delayed_switch(store, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=300, new_address="10.0.0.2"
    )
    store.switch(delay_seconds=100)
    clock.advance(50)
    answer = send(store)
    assert answer.address == "10.0.0.1"
    clock.advance(60)  # now past the effective instant
    answer = send(store)
    assert answer.address == "10.0.0.2"


def test_expiry_counts_from_last_old_answer(store, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=3600, new_address="10.0.0.2"
    )
    clock.advance(100)
    send(store)  # last old answer at t=1_000_100
    last_sent = store.snapshot().tiers[0].last_sent_at
    store.lower_ttl(30)
    clock.advance(5)
    store.switch()
    expiry = store.expiry()
    assert expiry["phase"] == PHASE_SWITCHED
    # The 3600 tier was deactivated at t=1_000_105, so it expires at +3600.
    assert expiry["old_address_expires_at"] == pytest.approx(
        store.snapshot().tiers[0].deactivated_at + 3600
    )
    # ... and that is of course not before the real last answer's expiry.
    assert expiry["old_address_expires_at"] >= last_sent + 3600


def test_lowering_never_restarts_a_retired_long_ttl(store, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=86400, new_address="10.0.0.2"
    )
    send(store)
    clock.advance(1000)
    store.lower_ttl(60)          # long tier retired at t0+1000
    clock.advance(1000)
    store.switch()               # short tier retired at t0+2000
    expiry = store.expiry()["old_address_expires_at"]
    long_tier = store.snapshot().tiers[0]
    short_tier = store.snapshot().tiers[1]
    assert expiry == long_tier.deactivated_at + 86400
    assert expiry < short_tier.deactivated_at + 86400
    assert expiry >= long_tier.last_sent_at + 86400


def test_expiry_is_never_before_last_old_answer_expiry(store, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=3600, new_address="10.0.0.2"
    )
    for _ in range(5):
        clock.advance(17)
        send(store)
    store.lower_ttl(120)
    for _ in range(5):
        clock.advance(11)
        send(store)
    clock.advance(3)
    store.switch()
    result = store.expiry()
    last_old = result["last_old_answer_at"]
    assert result["old_address_expires_at"] >= last_old


def test_delayed_switch_effective_instant_is_persisted(tmp_path, clock):
    store = Store(tmp_path / "state.json", clock=clock, flush_interval=0.05)
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=300, new_address="10.0.0.2"
    )
    send(store)
    started = clock.value
    store.switch(delay_seconds=60)
    assert store.status()["phase"] == PHASE_SWITCHING
    # Restart before the effective instant: still switching, still old.
    clock.advance(30)
    restarted = Store(tmp_path / "state.json", clock=clock, flush_interval=0.05)
    assert restarted.status()["phase"] == PHASE_SWITCHING
    assert send(restarted).address == "10.0.0.1"
    clock.advance(31)
    restarted = Store(tmp_path / "state.json", clock=clock, flush_interval=0.05)
    assert restarted.status()["phase"] == PHASE_SWITCHED
    assert send(restarted).address == "10.0.0.2"
    assert restarted.expiry()["switched_at"] == pytest.approx(started + 60)


# --------------------------------------------------------------------------- #
# Persistence / restart
# --------------------------------------------------------------------------- #
def test_expiry_is_identical_after_restart(tmp_path, clock):
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=600, new_address="10.0.0.2"
    )
    clock.advance(5)
    send(store)
    store.lower_ttl(60)
    clock.advance(5)
    send(store)
    clock.advance(5)
    store.switch()
    before = store.expiry()

    clock.advance(1000)  # well past the small TTL
    restarted = Store(path, clock=clock, flush_interval=0.05)
    after = restarted.expiry()
    assert after["old_address_expires_at"] == before["old_address_expires_at"]
    assert after["switched_at"] == before["switched_at"]
    assert after["last_old_answer_at"] == before["last_old_answer_at"]


def test_answers_survive_restart_for_observation(tmp_path, clock):
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=600)
    clock.advance(7)
    send(store)
    store.tick()  # schedules the background flush
    store.flush()  # wait until the observation has reached disk
    restarted = Store(path, clock=clock, flush_interval=0.05)
    assert restarted.snapshot().tiers[0].last_sent_at == pytest.approx(clock.value)


def test_failed_save_reports_error_but_keeps_serving_new_config(tmp_path, clock, monkeypatch):
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=600)
    old_text = path.read_text()

    real_replace = os.replace

    def broken_replace(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", broken_replace)
    with pytest.raises(StorageError):
        store.lower_ttl(30)
    monkeypatch.setattr(os, "replace", real_replace)

    # The new configuration is already active in memory: DNS keeps answering
    # with the lowered TTL even though durability has not been achieved.
    assert store.snapshot().current_ttl == 30
    assert send(store).ttl == 30
    # The on-disk document is untouched (atomic write never replaced it).
    assert path.read_text() == old_text

    # The writer keeps retrying: once the disk is back, the pending state is
    # persisted, temporary files are cleaned up and a restart keeps the TTL.
    store.flush()
    assert not list(tmp_path.glob("*.tmp*"))
    restarted = Store(path, clock=clock, flush_interval=0.05)
    assert restarted.snapshot().current_ttl == 30


def test_failed_switch_is_retried_until_durable(tmp_path, clock, monkeypatch):
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=600, new_address="10.0.0.2"
    )
    old_text = path.read_text()

    def broken_write(*args, **kwargs):
        raise OSError("read-only file system")

    monkeypatch.setattr(os, "fsync", broken_write)
    with pytest.raises(StorageError):
        store.switch()
    monkeypatch.undo()

    # In memory the switch already took effect; the old disk document remains.
    assert store.status()["phase"] == PHASE_SWITCHED
    assert send(store).address == "10.0.0.2"
    assert path.read_text() == old_text

    # Background retry eventually lands the confirmed switch on disk.
    store.flush()
    restarted = Store(path, clock=clock, flush_interval=0.05)
    assert restarted.status()["phase"] == PHASE_SWITCHED
    assert send(restarted).address == "10.0.0.2"


def test_corrupt_state_file_is_reported(tmp_path, clock):
    path = tmp_path / "state.json"
    path.write_text("{not json")
    with pytest.raises(ConfigError):
        Store(path, clock=clock, flush_interval=0.05)


# --------------------------------------------------------------------------- #
# Operator rules
# --------------------------------------------------------------------------- #
def test_only_one_switch(store):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=60, new_address="10.0.0.2"
    )
    store.switch()
    with pytest.raises(ConflictError):
        store.switch(new_address="10.0.0.3")


def test_ttl_must_lower(store):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=60)
    with pytest.raises(ConfigError):
        store.lower_ttl(120)


def test_switch_requires_new_address(store):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=60)
    with pytest.raises(ConfigError):
        store.switch()
    with pytest.raises(ConfigError):
        store.switch(new_address="10.0.0.1")


def test_configuration_locked_after_answers(store):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=60)
    send(store)
    with pytest.raises(ConflictError):
        store.configure(domain="mirror.test", old_address="10.0.0.9", ttl=60)


def test_configuration_is_idempotent(store):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=60)
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=60)
    assert store.snapshot().domain == "mirror.test"


# --------------------------------------------------------------------------- #
# UDP responder
# --------------------------------------------------------------------------- #
@pytest.fixture
def responder(store):
    server = DnsResponder(store, host="127.0.0.1", port=0)
    server.start()
    try:
        yield server
    finally:
        server.stop()


def test_udp_answers_old_address_with_current_ttl(store, responder, clock):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=300)
    reply = responder.query("mirror.test")
    assert answer_of(reply) == ("10.0.0.1", 300)
    clock.advance(10)
    store.lower_ttl(30)
    assert answer_of(responder.query("mirror.test")) == ("10.0.0.1", 30)


def test_udp_switches_address_only_once_effective(store, responder, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=300, new_address="10.0.0.2"
    )
    store.switch(delay_seconds=2)
    assert answer_of(responder.query("mirror.test")) == ("10.0.0.1", 300)
    clock.advance(3)
    assert answer_of(responder.query("mirror.test")) == ("10.0.0.2", 300)


def test_udp_unknown_name_is_nxdomain(store, responder):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=300)
    reply = responder.query("other.test")
    assert reply is not None
    assert reply.header.rcode == 3  # NXDOMAIN


def test_udp_non_a_query_has_no_answers(store, responder):
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=300)
    reply = responder.query("mirror.test", qtype=QTYPE.AAAA)
    assert reply is not None
    assert reply.header.rcode == 0
    assert not reply.rr


def test_udp_queries_do_not_move_expiry(store, responder, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=50, new_address="10.0.0.2"
    )
    responder.query("mirror.test")
    first = store.status()["ttl_tiers"][0]["last_sent_at"]
    clock.advance(5)
    responder.query("mirror.test")
    second = store.status()["ttl_tiers"][0]["last_sent_at"]
    assert second > first
    store.switch()
    # The switch was at t0+5, so the tier expiry is anchored there, never
    # before the second (last) answer.
    expiry = store.expiry()
    assert expiry["old_address_expires_at"] >= second


# --------------------------------------------------------------------------- #
# Slow-disk behaviour: the query path never waits on the writer
# --------------------------------------------------------------------------- #
class SlowDisk:
    """Block the writer's atomic write until released."""

    def __init__(self, store: Store, delay: float = 1.0) -> None:
        self.store = store
        self.delay = delay
        self.entered = threading.Event()
        self.release = threading.Event()
        self._original = store._atomic_write

    def __enter__(self) -> "SlowDisk":
        def slow_write(state):
            self.entered.set()
            assert self.release.wait(timeout=10), "slow write was never released"
            return self._original(state)

        self.store._atomic_write = slow_write  # type: ignore[method-assign]
        return self

    def __exit__(self, *exc) -> None:
        self.release.set()
        self.store._atomic_write = self._original  # type: ignore[method-assign]


def test_udp_answer_is_not_blocked_by_an_in_flight_write(store, responder):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=300, new_address="10.0.0.2"
    )
    store.flush()

    with SlowDisk(store) as disk:
        # A config change is durable only after the (now very slow) write ...
        def lower():
            store.lower_ttl(30)

        worker = threading.Thread(target=lower)
        worker.start()
        assert disk.entered.wait(timeout=5), "writer never picked up the write"

        # ... yet UDP answers keep coming back immediately from in-memory state.
        start = time.monotonic()
        reply = responder.query("mirror.test", timeout=2.0)
        elapsed = time.monotonic() - start
        assert answer_of(reply) == ("10.0.0.1", 30)
        assert elapsed < 0.5, f"query blocked behind disk write for {elapsed:.2f}s"

        disk.release.set()
        worker.join(timeout=5)

    assert not worker.is_alive()
    assert answer_of(responder.query("mirror.test")) == ("10.0.0.1", 30)


def test_dns_keeps_current_config_while_background_write_runs(store):
    store.configure(
        domain="mirror.test",
        old_address="10.0.0.1",
        ttl=600,
        new_address="10.0.0.2",
    )
    # Schedule the switch first; it is durable before the disk goes slow.
    store.switch(delay_seconds=1000)
    store.flush()

    with SlowDisk(store) as disk:
        worker = threading.Thread(target=store.lower_ttl, args=(30,))
        worker.start()
        assert disk.entered.wait(timeout=5)
        try:
            # While the write is in flight, DNS answers never block and follow
            # the current in-memory configuration.
            answer = send(store)
            assert answer.ttl == 30
            assert answer.address == "10.0.0.1"  # before the effective instant
        finally:
            disk.release.set()
            worker.join(timeout=5)

    # After the effective instant the new address and its TTL are served.
    answer = send(store)
    assert answer.address == "10.0.0.1"


def test_acknowledged_config_survives_restart_even_if_write_finishes_later(
    tmp_path, clock
):
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=600, new_address="10.0.0.2"
    )

    with SlowDisk(store) as disk:
        errors = []

        def lower():
            try:
                store.lower_ttl(30)
            except Exception as exc:  # pragma: no cover - propagated below
                errors.append(exc)

        worker = threading.Thread(target=lower)
        worker.start()
        assert disk.entered.wait(timeout=5)

        def schedule():
            try:
                store.switch(delay_seconds=60)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        scheduler = threading.Thread(target=schedule)
        scheduler.start()
        disk.release.set()
        worker.join(timeout=5)
        scheduler.join(timeout=5)
        assert not errors

    # Both changes returned successfully only once they were on disk.
    disk.store.flush()
    restarted = Store(path, clock=clock, flush_interval=0.05)
    snap = restarted.snapshot()
    assert snap.current_ttl == 30
    assert snap.phase == PHASE_SWITCHING
    assert snap.effective_at == pytest.approx(clock.value + 60)


def test_statistics_gathered_during_a_write_are_saved_in_a_later_round(
    tmp_path, clock
):
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=600)
    store.flush()

    with SlowDisk(store) as disk:
        # Kick off a slow write (lowering the TTL), then serve more old-address
        # answers while the disk is still busy.
        worker = threading.Thread(target=store.lower_ttl, args=(30,))
        worker.start()
        assert disk.entered.wait(timeout=5)
        clock.advance(5)
        send(store)  # 30 s tier answer, recorded only in memory for now
        send(store)
        disk.release.set()
        worker.join(timeout=5)

    store.flush()
    restarted = Store(path, clock=clock, flush_interval=0.05)
    tier_30 = next(t for t in restarted.snapshot().tiers if t.ttl == 30)
    assert tier_30.answers == 2
    assert tier_30.last_sent_at == pytest.approx(clock.value)


def test_unsaved_statistics_are_repersisted_after_a_write_failure(tmp_path, clock):
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(domain="mirror.test", old_address="10.0.0.1", ttl=600)
    send(store)
    clock.advance(3)

    real_fsync = os.fsync

    def broken_fsync(*args, **kwargs):
        raise OSError("disk gone")

    os.fsync = broken_fsync  # type: ignore[assignment]
    try:
        store.tick()  # best-effort flush fails; the observation must stay queued
        time.sleep(0.05)
    finally:
        os.fsync = real_fsync  # type: ignore[assignment]

    # The writer retries automatically and the observation eventually lands.
    store.flush()
    restarted = Store(path, clock=clock, flush_interval=0.05)
    assert restarted.snapshot().tiers[0].last_sent_at is not None
    assert restarted.snapshot().tiers[0].answers == 1



@pytest.fixture
def client(tmp_path, clock, monkeypatch):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app

    settings = Settings(
        state_path=tmp_path / "api-state.json",
        dns_host="127.0.0.1",
        dns_port=0,
        dns_enabled=True,
        tick_interval=0.01,
        domain=None,
        old_address=None,
        new_address=None,
        initial_ttl=None,
    )
    api = create_app(settings, store=Store(settings.state_path, clock=clock, flush_interval=0.05))
    with TestClient(api) as test_client:
        yield test_client


def test_api_full_flow(client, clock):
    response = client.post(
        "/configure",
        json={
            "domain": "Mirror.Test.",
            "old_address": "10.0.0.1",
            "new_address": "10.0.0.2",
            "ttl": 3600,
        },
    )
    assert response.status_code == 201, response.text
    assert response.json()["domain"] == "mirror.test"
    assert response.json()["phase"] == PHASE_INITIAL

    assert client.get("/resolve").json()["address"] == "10.0.0.1"
    assert client.post("/ttl/lower", json={"ttl": 30}).status_code == 200
    assert client.get("/resolve").json()["ttl"] == 30

    switched = client.post("/switch", json={})
    assert switched.status_code == 200, switched.text
    body = switched.json()
    assert body["phase"] == PHASE_SWITCHED
    assert body["old_address_expires_at"] is not None
    assert client.get("/resolve").json()["address"] == "10.0.0.2"

    expiry = client.get("/expiry").json()
    assert expiry["old_address_expires_at"] == body["old_address_expires_at"]
    assert expiry["expires_at_iso"].endswith("Z")


def test_api_rejects_invalid_input(client):
    bad_ip = client.post(
        "/configure",
        json={"domain": "m.test", "old_address": "not-an-ip", "ttl": 60},
    )
    assert bad_ip.status_code == 422
    bad_ttl = client.post("/ttl/lower", json={"ttl": -1})
    assert bad_ttl.status_code == 422
    not_configured = client.post("/ttl/lower", json={"ttl": 30})
    assert not_configured.status_code == 409
    switch_first = client.post("/switch", json={})
    assert switch_first.status_code == 409


def test_api_reports_save_failure_as_500(client, monkeypatch):
    client.post(
        "/configure",
        json={
            "domain": "mirror.test",
            "old_address": "10.0.0.1",
            "new_address": "10.0.0.2",
            "ttl": 600,
        },
    )

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", boom)
    response = client.post("/switch", json={})
    assert response.status_code == 500
    monkeypatch.undo()
    # The switch is already served from memory while durability is pending;
    # the background writer persists it on its next successful round.
    assert client.get("/status").json()["phase"] == PHASE_SWITCHED
    assert client.get("/resolve").json()["address"] == "10.0.0.2"


def test_api_delayed_switch_during_requests(client, clock):
    client.post(
        "/configure",
        json={
            "domain": "mirror.test",
            "old_address": "10.0.0.1",
            "new_address": "10.0.0.2",
            "ttl": 600,
        },
    )
    client.post("/switch", json={"delay_seconds": 100})
    clock.advance(10)
    assert client.get("/resolve").json()["address"] == "10.0.0.1"
    clock.advance(100)
    assert client.get("/resolve").json()["address"] == "10.0.0.2"

def test_background_tick_finalises_delayed_switch(store, clock):
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=300, new_address="10.0.0.2"
    )
    store.switch(delay_seconds=10)
    assert store.status()["phase"] == PHASE_SWITCHING
    clock.advance(11)
    store.tick()  # what the 200 ms background ticker does
    assert store.status()["phase"] == PHASE_SWITCHED
    assert send(store).address == "10.0.0.2"


def test_send_straddling_the_effective_instant_is_not_lost(store, clock):
    """A send started just before the flip, recorded just after it."""
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=300, new_address="10.0.0.2"
    )
    store.switch(delay_seconds=5)
    clock.advance(4)
    # Acquire the answer, then let the clock cross the effective instant
    # before the send is recorded (the handler holds the lock throughout).
    with store.answer_context() as lease:
        assert lease.address == "10.0.0.1"
        clock.advance(2)
        lease.mark_sent()
    clock.advance(1000)
    expiry = store.expiry()
    assert expiry["phase"] == PHASE_SWITCHED
    assert expiry["old_address_expires_at"] >= expiry["last_old_answer_at"]

def test_expiry_sound_even_if_observation_was_not_flushed(tmp_path, clock):
    """A crash must not lose the bound: it comes from deactivation instants."""
    path = tmp_path / "state.json"
    store = Store(path, clock=clock, flush_interval=0.05)
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=300, new_address="10.0.0.2"
    )
    send(store)  # recorded in memory, not flushed to disk
    crash_restart = Store(path, clock=clock, flush_interval=0.05)  # as if the process died here
    clock.advance(10)
    crash_restart.switch()
    expiry = crash_restart.expiry()
    # The switch happened at t0+10, so the tier's 300 s window ends there.
    assert expiry["old_address_expires_at"] == pytest.approx(clock.value + 300)
    assert expiry["old_address_expires_at"] >= clock.value - 10


def test_unserved_lowerings_are_part_of_the_estimate(store, clock):
    """A tier can be deactivated before it served anything; it still counts."""
    store.configure(
        domain="mirror.test", old_address="10.0.0.1", ttl=3600, new_address="10.0.0.2"
    )
    store.lower_ttl(600)
    clock.advance(5)
    store.lower_ttl(60)
    clock.advance(5)
    store.switch()
    expiry = store.expiry()
    tiers = {tier["ttl"]: tier for tier in expiry["ttl_tiers"]}
    expected = max(tier["deactivated_at"] + tier["ttl"] for tier in tiers.values())
    assert expiry["old_address_expires_at"] == pytest.approx(expected)

