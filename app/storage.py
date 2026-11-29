"""Persistent state machine for the mirror-site DNS switchover service.

Operator workflow
-----------------
1. ``configure`` publishes one name with the current ("old") address and an
   initial TTL.
2. ``lower_ttl`` lowers the TTL used for answers that still carry the old
   address, so downstream caches drop it quickly after the change.
3. ``switch`` changes the address.  Until the change takes effect (optionally
   delayed) queries are still answered from the old configuration; after it
   takes effect only the new configuration is used.  Only one switch is
   supported.
4. ``expiry`` answers: at the latest when may a resolver still hand out the
   old address?

Timing model
------------
Answers are grouped into *TTL tiers*.  A tier is created when a TTL starts
being served and is **deactivated** when the service stops serving it (a
lowering, or the address switch taking effect).  Because the tier stops being
served at that instant, every answer that ever carried its TTL was sent no later
than ``deactivated_at``, so its cache expiry is no later than
``deactivated_at + ttl``.  This is the conservative per-tier estimate used for
the published answer; it needs no per-send observation and therefore survives a
crash that lost an unflushed observation.

The final answer is the maximum of ``deactivated_at + ttl`` over all tiers:

* it is never earlier than the expiry of the last old-address answer, because
  the deactivation instant is never earlier than the last send (a tier deadline
  is additionally raised to ``last_sent_at`` for a send that straddled the
  deactivation instant), and
* a long TTL that was lowered/deactivated *before* the switch keeps its own
  deactivation instant; the switch only deactivates the tier that is still
  active and never restarts a retired tier's clock.

Persistence
-----------
Everything above is a function of absolute UNIX epochs stored in one JSON
document, so the final answer is identical after a restart.  Writes are atomic
(temporary file + fsync + ``os.replace``) and a new state is published in
memory only after the document has been written: if saving fails, the previous
configuration remains active both in memory and on disk.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterator, List, Optional

log = logging.getLogger(__name__)

SCHEMA_VERSION = 1
MAX_TTL = 2**31 - 1

PHASE_INITIAL = "initial"      # old address, initial TTL
PHASE_SWITCHING = "switching"  # old address until effective_at
PHASE_SWITCHED = "switched"    # only the new configuration is served


class ConfigError(Exception):
    """Invalid operator request."""


class ConflictError(ConfigError):
    """Request is valid but not allowed in the current phase."""


class StorageError(Exception):
    """The state document could not be saved."""


@dataclass
class TtlTier:
    """One TTL that old-address answers were served with."""

    ttl: int
    activated_at: float
    deactivated_at: Optional[float] = None
    # Observation only; the published deadline deliberately uses the
    # deactivation instant (a safe upper bound, see module docs).
    answers: int = 0
    last_sent_at: Optional[float] = None

    @property
    def active(self) -> bool:
        return self.deactivated_at is None

    def deactivate(self, at: float) -> None:
        if self.deactivated_at is None:
            self.deactivated_at = at

    def expiry(self) -> Optional[float]:
        """Latest instant an answer served with this tier can be cached.

        Anchored to the tier's deactivation instant, but never before the last
        answer observed being sent with it (a send can straddle the
        deactivation instant while it holds the lock).  The deactivation
        anchor makes the value a sound upper bound even if an observation was
        not flushed to disk before a crash.
        """
        if self.deactivated_at is None:
            return None
        anchor = self.deactivated_at
        if self.last_sent_at is not None and self.last_sent_at > anchor:
            anchor = self.last_sent_at
        return anchor + self.ttl

    def to_dict(self) -> dict:
        return {
            "ttl": self.ttl,
            "activated_at": self.activated_at,
            "deactivated_at": self.deactivated_at,
            "answers": self.answers,
            "last_sent_at": self.last_sent_at,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "TtlTier":
        return cls(
            ttl=int(data["ttl"]),
            activated_at=float(data.get("activated_at", 0.0)),
            deactivated_at=_opt_float(data.get("deactivated_at")),
            answers=int(data.get("answers", 0)),
            last_sent_at=_opt_float(data.get("last_sent_at")),
        )


@dataclass
class Answer:
    """Decision for one DNS answer, valid while the store lock is held."""

    address: str
    ttl: int
    old: bool
    # Set by the transport after the datagram has been handed to the kernel.
    sent: bool = False


class AnswerLease:
    """Handle yielded by :meth:`Store.answer_context`; holds the store lock."""

    __slots__ = ("_store", "answer", "sent_at")

    def __init__(self, store: "Store", answer: Optional[Answer]) -> None:
        self._store = store
        self.answer = answer
        self.sent_at: Optional[float] = None

    @property
    def address(self) -> Optional[str]:
        return self.answer.address if self.answer is not None else None

    @property
    def ttl(self) -> Optional[int]:
        return self.answer.ttl if self.answer is not None else None

    @property
    def old(self) -> bool:
        return bool(self.answer is not None and self.answer.old)

    def refresh(self) -> Optional[Answer]:
        """Re-decide the answer right before sending (still under the lock)."""
        self.answer = self._store._refresh_locked(self)
        return self.answer

    def mark_sent(self) -> None:
        """Record the post-send instant; call immediately after ``sendto``."""
        self.sent_at = self._store.clock()
        if self.answer is not None:
            self.answer.sent = True


@dataclass
class State:
    domain: str = ""
    old_address: str = ""
    new_address: str = ""
    initial_ttl: int = 3600
    current_ttl: int = 3600
    new_ttl: int = 3600
    phase: str = PHASE_INITIAL
    effective_at: Optional[float] = None
    switched_at: Optional[float] = None
    tiers: List[TtlTier] = field(default_factory=list)
    # Frozen answer to "when is the old address finally out of caches?".
    old_address_expires_at: Optional[float] = None
    last_old_answer_at: Optional[float] = None

    # -- serialisation -------------------------------------------------- #
    def to_dict(self) -> dict:
        return {
            "schema_version": SCHEMA_VERSION,
            "domain": self.domain,
            "old_address": self.old_address,
            "new_address": self.new_address,
            "initial_ttl": self.initial_ttl,
            "current_ttl": self.current_ttl,
            "new_ttl": self.new_ttl,
            "phase": self.phase,
            "effective_at": self.effective_at,
            "switched_at": self.switched_at,
            "tiers": [tier.to_dict() for tier in self.tiers],
            "old_address_expires_at": self.old_address_expires_at,
            "last_old_answer_at": self.last_old_answer_at,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "State":
        try:
            version = int(data.get("schema_version", 0))
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid schema version") from exc
        if version != SCHEMA_VERSION:
            raise ValueError(f"unsupported state schema version {version}")
        phase = str(data.get("phase", PHASE_INITIAL))
        if phase not in (PHASE_INITIAL, PHASE_SWITCHING, PHASE_SWITCHED):
            raise ValueError(f"unknown phase {phase!r}")
        state = cls(
            domain=str(data.get("domain", "")),
            old_address=str(data.get("old_address", "")),
            new_address=str(data.get("new_address", "")),
            initial_ttl=int(data.get("initial_ttl", 3600)),
            current_ttl=int(data.get("current_ttl", 3600)),
            new_ttl=int(data.get("new_ttl", 3600)),
            phase=phase,
            effective_at=_opt_float(data.get("effective_at")),
            switched_at=_opt_float(data.get("switched_at")),
            tiers=[TtlTier.from_dict(t) for t in data.get("tiers", [])],
            old_address_expires_at=_opt_float(data.get("old_address_expires_at")),
            last_old_answer_at=_opt_float(data.get("last_old_answer_at")),
        )
        if state.phase != PHASE_INITIAL and not state.configured():
            raise ValueError("switched state without a configured domain")
        return state

    # -- helpers -------------------------------------------------------- #
    def configured(self) -> bool:
        return bool(self.domain and self.old_address and self.new_address)

    def active_tier(self) -> Optional[TtlTier]:
        for tier in self.tiers:
            if tier.active:
                return tier
        return None

    def old_address_deadline(self) -> Optional[float]:
        """Worst-case moment an old-address answer leaves a resolver cache.

        Every deactivated tier contributes ``deactivated_at + ttl``.  Because a
        tier stops being served at its deactivation instant, every answer that
        ever carried its TTL was sent at or before that instant, so the value
        is never earlier than any real ``sent_at + ttl``.  This bound needs no
        per-send observation, so it survives a crash between flushes.
        """
        deadlines = [
            tier.expiry() for tier in self.tiers if tier.expiry() is not None
        ]
        return max(deadlines) if deadlines else None


def _opt_float(value) -> Optional[float]:
    return float(value) if value is not None else None


class Store:
    """Thread-safe, crash-safe store and state machine."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        clock: Callable[[], float] = time.time,
        flush_interval: float = 1.0,
    ) -> None:
        self.path = Path(path)
        self._clock = clock
        self._flush_interval = flush_interval
        self._lock = threading.RLock()
        self._dirty = False
        self._last_flush = 0.0
        self._state = self._load()
        # A scheduled switch may have taken effect while the process was down;
        # finalising is deterministic and idempotent.
        with self._lock:
            if self._finalise_locked(self._state, self._clock()):
                self._save_locked(best_effort=True)

    # ------------------------------------------------------------------ #
    @property
    def clock(self) -> Callable[[], float]:
        return self._clock

    def _load(self) -> State:
        try:
            raw = self.path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return State()
        except OSError as exc:
            raise ConfigError(f"cannot read state file {self.path}: {exc}") from exc
        try:
            return State.from_dict(json.loads(raw))
        except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
            raise ConfigError(
                f"state file {self.path} is unreadable: {exc}"
            ) from exc

    # -- persistence ---------------------------------------------------- #
    def _write_locked(self, state: State, best_effort: bool = False) -> None:
        """Atomically write ``state``.  Caller holds the lock."""
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps(state.to_dict(), indent=2, sort_keys=True)
            fd, tmp_name = tempfile.mkstemp(
                prefix=self.path.name + ".",
                suffix=".tmp",
                dir=str(self.path.parent),
            )
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(payload)
                    fh.flush()
                    os.fsync(fh.fileno())
                if self.path.is_dir():
                    raise IsADirectoryError(
                        f"{self.path} is a directory, not a state file"
                    )
                os.replace(tmp_name, self.path)
            except BaseException:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise
        except OSError as exc:
            self._dirty = True
            if best_effort:
                log.warning("could not persist state to %s: %s", self.path, exc)
                return
            raise StorageError(
                f"could not save state to {self.path}: {exc}; "
                "the previous configuration remains active"
            ) from exc
        self._dirty = False
        self._last_flush = self._clock()

    def _save_locked(self, best_effort: bool = False) -> None:
        self._write_locked(self._state, best_effort=best_effort)

    # -- read-only views ------------------------------------------------ #
    def snapshot(self) -> State:
        with self._lock:
            return State.from_dict(self._state.to_dict())

    @property
    def domain(self) -> str:
        """Configured name (cheap; used on the DNS hot path)."""
        with self._lock:
            return self._state.domain

    def status(self, now: Optional[float] = None) -> dict:
        with self._lock:
            if now is None:
                now = self._clock()
            self._finalise_locked(self._state, now)
            return self._describe_locked(now)

    def expiry(self, now: Optional[float] = None) -> dict:
        """The operator's final question.  See :meth:`_describe_locked`."""
        with self._lock:
            if now is None:
                now = self._clock()
            self._finalise_locked(self._state, now)
            return self._describe_locked(now)

    # -- DNS hot path ---------------------------------------------------- #
    @contextmanager
    def answer_context(self, record: bool = True) -> Iterator["AnswerLease"]:
        """Hold the state lock from deciding an answer until it is sent.

        The transport must

        1. call :meth:`AnswerLease.refresh` immediately before building the
           packet (picks up a switch that fell due meanwhile),
        2. send the datagram inside the ``with`` block, and
        3. call :meth:`AnswerLease.mark_sent` right after the send.

        The switch needs the same lock, so it cannot take effect between the
        decision and the send.  ``mark_sent`` reads the clock *after* the
        datagram left, so a recorded instant is never before the real send and
        ``sent_at + ttl`` is never earlier than a downstream cache expiry.
        """
        with self._lock:
            now = self._clock()
            self._finalise_locked(self._state, now)
            lease = AnswerLease(self, self._decide_locked(now))
            try:
                yield lease
            finally:
                answer = lease.answer
                if record and answer is not None and answer.old and answer.sent:
                    sent_at = (
                        lease.sent_at
                        if lease.sent_at is not None
                        else self._clock()
                    )
                    self._record_locked(answer, sent_at)

    def _refresh_locked(self, lease: "AnswerLease") -> Optional[Answer]:
        now = self._clock()
        self._finalise_locked(self._state, now)
        lease.answer = self._decide_locked(now)
        return lease.answer

    def _decide_locked(self, now: float) -> Optional[Answer]:
        state = self._state
        if state.phase == PHASE_SWITCHED:
            if not state.new_address:
                return None
            return Answer(state.new_address, state.new_ttl, old=False)
        if not state.old_address:
            return None
        # During the whole switching phase (until effective_at) the old
        # address keeps being answered, with the currently lowered TTL.
        return Answer(state.old_address, state.current_ttl, old=True)

    def _record_locked(self, answer: Answer, sent_at: float) -> None:
        # Find the tier by TTL.  It may already have been deactivated if this
        # send straddled the deactivation instant; the observation still has
        # to be recorded so the deadline can be corrected to the real send.
        tier = next(
            (t for t in self._state.tiers if t.ttl == answer.ttl), None
        )
        if tier is None:
            return
        tier.answers += 1
        if tier.last_sent_at is None or sent_at > tier.last_sent_at:
            tier.last_sent_at = sent_at
        if (
            self._state.last_old_answer_at is None
            or sent_at > self._state.last_old_answer_at
        ):
            self._state.last_old_answer_at = sent_at
        self._dirty = True

    # -- operator operations -------------------------------------------- #
    def configure(
        self,
        domain: str,
        old_address: str,
        ttl: int,
        new_address: Optional[str] = None,
        new_ttl: Optional[int] = None,
    ) -> dict:
        def apply(state: State, now: float) -> None:
            if state.phase != PHASE_INITIAL or state.tiers:
                same = (
                    state.phase == PHASE_INITIAL
                    and state.domain == domain
                    and state.old_address == old_address
                    and state.new_address == (new_address or "")
                    and state.initial_ttl == ttl
                    and state.current_ttl == ttl
                    and state.new_ttl
                    == (ttl if new_ttl is None else new_ttl)
                )
                if same:
                    # Re-applying the exact same setup is idempotent.
                    return
                raise ConflictError(
                    "configuration is locked once DNS answers exist or a "
                    "switch has been requested"
                )
            state.domain = domain
            state.old_address = old_address
            state.new_address = new_address or ""
            state.initial_ttl = ttl
            state.current_ttl = ttl
            state.new_ttl = ttl if new_ttl is None else new_ttl
            state.phase = PHASE_INITIAL
            state.effective_at = None
            state.switched_at = None
            state.tiers = [TtlTier(ttl=ttl, activated_at=now)]
            state.old_address_expires_at = None
            state.last_old_answer_at = None

        return self._commit(apply)

    def lower_ttl(self, ttl: int) -> dict:
        def apply(state: State, now: float) -> None:
            if state.phase == PHASE_SWITCHED:
                raise ConflictError("the address switch has already completed")
            if not state.domain or not state.old_address:
                raise ConflictError("configure the domain and addresses first")
            if ttl > state.current_ttl:
                raise ConfigError(
                    f"new TTL {ttl} must not be higher than the current TTL "
                    f"{state.current_ttl}"
                )
            if ttl == state.current_ttl:
                return
            active = state.active_tier()
            if active is not None:
                # The retiring tier's deadline is anchored to *its* last
                # serving instant; a later switch will not touch it again.
                active.deactivate(now)
            state.current_ttl = ttl
            state.tiers.append(TtlTier(ttl=ttl, activated_at=now))

        return self._commit(apply)

    def switch(
        self,
        new_address: Optional[str] = None,
        new_ttl: Optional[int] = None,
        delay_seconds: float = 0.0,
    ) -> dict:
        def apply(state: State, now: float) -> None:
            if state.phase != PHASE_INITIAL:
                raise ConflictError(
                    "only one address switch is supported and it has already "
                    "been requested"
                )
            if not state.domain or not state.old_address:
                raise ConflictError("configure the domain and addresses first")
            if new_address is not None:
                state.new_address = new_address
            if new_ttl is not None:
                state.new_ttl = new_ttl
            if not state.new_address:
                raise ConfigError("a new address is required for the switch")
            if state.new_address == state.old_address:
                raise ConfigError(
                    "the new address must differ from the old address"
                )
            state.phase = PHASE_SWITCHING
            state.effective_at = now + max(0.0, float(delay_seconds))
            # A zero-delay switch is effective immediately.  A delayed switch
            # is finalised by the ticker or by the next DNS query / status
            # call once effective_at is reached.
            self._finalise_locked(state, now)

        return self._commit(apply)

    def update_new_ttl(self, ttl: int) -> dict:
        """Change the TTL served with the new address *before* the switch."""

        def apply(state: State, now: float) -> None:
            if state.phase == PHASE_SWITCHED:
                raise ConflictError("the address switch has already completed")
            if state.phase == PHASE_SWITCHING:
                raise ConflictError(
                    "the new TTL cannot change once the switch is in progress"
                )
            if not state.domain or not state.old_address:
                raise ConflictError("configure the domain and addresses first")
            state.new_ttl = ttl

        return self._commit(apply)

    # -- maintenance ------------------------------------------------------ #
    def tick(self) -> None:
        """Finalise a due scheduled switch and flush observations."""
        with self._lock:
            now = self._clock()
            changed = self._finalise_locked(self._state, now)
            if changed:
                self._save_locked(best_effort=True)
            elif self._dirty and (now - self._last_flush) >= self._flush_interval:
                self._save_locked(best_effort=True)

    # -- internals -------------------------------------------------------- #
    def _finalise_locked(self, state: State, now: float) -> bool:
        if state.phase != PHASE_SWITCHING:
            return False
        if state.effective_at is None or now < state.effective_at:
            return False
        active = state.active_tier()
        if active is not None:
            # Only the tier that is still being served is deactivated now.
            # Every tier retired earlier keeps its own, earlier deadline.
            active.deactivate(state.effective_at)
        state.phase = PHASE_SWITCHED
        state.switched_at = state.effective_at
        deadline = state.old_address_deadline()
        # With no old answers ever served there is nothing cached; the old
        # address stops being usable at the effective instant.
        state.old_address_expires_at = (
            deadline if deadline is not None else state.effective_at
        )
        self._dirty = True
        return True

    def _commit(self, fn: Callable[[State, float], None]) -> dict:
        with self._lock:
            now = self._clock()
            working = State.from_dict(self._state.to_dict())
            # A due switch always wins over a new operation.
            self._finalise_locked(working, now)
            fn(working, now)
            # Write first, publish second: if saving fails, the previous
            # configuration stays active in memory and on disk.
            self._write_locked(working)
            self._state = working
            return self._describe_locked(now)

    def _describe_locked(self, now: float) -> dict:
        state = self._state
        switched = state.phase == PHASE_SWITCHED
        if switched:
            expires_at = state.old_address_expires_at
            last_old = state.last_old_answer_at
        else:
            # Provisional estimate while old answers may still be served: the
            # active tier is counted as if it stopped right now.  A later
            # switch (or the next lowering) can only move the answer later,
            # never earlier than a real last old answer.
            deadlines = [
                tier.expiry() for tier in state.tiers if tier.expiry() is not None
            ]
            active = state.active_tier()
            if active is not None:
                deadlines.append(now + active.ttl)
            expires_at = max(deadlines) if deadlines else None
            sent = [
                tier.last_sent_at
                for tier in state.tiers
                if tier.last_sent_at is not None
            ]
            last_old = max(sent) if sent else None
        tiers = []
        for tier in state.tiers:
            # While the tier is active, an answer served right now could still
            # be cached until now + ttl; report that as its provisional deadline.
            expiry = tier.expiry()
            if expiry is None:
                expiry = now + tier.ttl
            tiers.append(
                {
                    "ttl": tier.ttl,
                    "active": tier.active,
                    "answers": tier.answers,
                    "activated_at": tier.activated_at,
                    "activated_at_iso": _iso(tier.activated_at),
                    "deactivated_at": tier.deactivated_at,
                    "deactivated_at_iso": _iso(tier.deactivated_at),
                    "last_sent_at": tier.last_sent_at,
                    "last_sent_at_iso": _iso(tier.last_sent_at),
                    "expires_at": expiry,
                    "expires_at_iso": _iso(expiry),
                }
            )
        last_old_expiry = None
        answered = [t for t in state.tiers if t.last_sent_at is not None]
        if answered:
            newest = max(answered, key=lambda t: t.last_sent_at)
            last_old_expiry = newest.last_sent_at + newest.ttl
        answer = {
            "domain": state.domain or None,
            "old_address": state.old_address or None,
            "new_address": state.new_address or None,
            "phase": state.phase,
            "switched": switched,
            # "final" is true only once the switch is effective, after which
            # the answer no longer moves.
            "final": switched,
            "provisional": not switched,
            "initial_ttl": state.initial_ttl,
            "current_ttl": state.current_ttl,
            "new_ttl": state.new_ttl,
            "effective_at": state.effective_at,
            "effective_at_iso": _iso(state.effective_at),
            "switched_at": state.switched_at,
            "switched_at_iso": _iso(state.switched_at),
            "serving_address": (
                state.new_address if switched else (state.old_address or None)
            ),
            "serving_ttl": state.new_ttl if switched else state.current_ttl,
            "last_old_answer_at": last_old,
            "last_old_answer_at_iso": _iso(last_old),
            "last_old_answer_expires_at": last_old_expiry,
            "last_old_answer_expires_at_iso": _iso(last_old_expiry),
            # The operator's final answer.  It is never earlier than the expiry
            # of the last old-address answer (``not_before``).
            "old_address_expires_at": expires_at,
            "old_address_expires_at_iso": _iso(expires_at),
            "expires_at": expires_at,
            "expires_at_iso": _iso(expires_at),
            "cached_until": _iso(expires_at),
            "not_before": last_old_expiry,
            "expires_in": (
                max(0.0, expires_at - now) if expires_at is not None else None
            ),
            "ttl_tiers": tiers,
        }
        return answer

    # -- reset (tests / lab use) ------------------------------------------ #
    def reset(self) -> dict:
        """Forget all configuration and timing history."""

        def apply(state: State, now: float) -> None:
            fresh = State()
            for f in State.__dataclass_fields__:  # type: ignore[attr-defined]
                setattr(state, f, getattr(fresh, f))

        return self._commit(apply)


def _iso(timestamp: Optional[float]) -> Optional[str]:
    if timestamp is None:
        return None
    from datetime import datetime, timezone

    return (
        datetime.fromtimestamp(timestamp, tz=timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )
