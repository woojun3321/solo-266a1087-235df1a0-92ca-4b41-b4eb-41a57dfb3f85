"""UDP DNS responder for the single mirror-site domain.

Only ``A`` queries for the configured name are answered with an answer
section; other names get ``NXDOMAIN`` and other query types for the name get
``NOERROR`` with no answers.  The responder is authoritative for exactly one
name and never recurses.

The query path never performs disk I/O.  ``dnslib``'s stock ``DNSHandler``
sends the packed reply after ``resolver.resolve`` returns, which would leave a
window where a switch could take effect between choosing the old address and
sending it.  Our handler keeps the in-memory state lock from the moment an
answer is selected until the datagram has been handed to the kernel,
re-decides the answer immediately before packing (so a scheduled switch that
fell due while the request was queued is honoured), and records the send with
the post-send clock.  Persistence is the store's background writer's job, so a
slow disk cannot delay an answer.  Hence

* no old-address answer is emitted once the switch has taken effect,
* every recorded send instant is at or after the real send, so the reported
  expiry is never earlier than a real downstream cache expiry, and
* a query is answered even while a state write is still in flight.
"""

from __future__ import annotations

import logging
import socket
import threading
from typing import Optional, Tuple

from dnslib import A, DNSRecord, QTYPE, RCODE, RR
from dnslib.server import DNSHandler, DNSServer, DNSLogger, UDPServer

from .storage import Store

log = logging.getLogger(__name__)


def normalise_name(name: str) -> str:
    name = name.strip().rstrip(".")
    if not name:
        raise ValueError("domain must not be empty")
    return name.lower()


class MirrorResolver:
    """Builds the reply skeleton for one request from a state snapshot."""

    def __init__(self, store: Store) -> None:
        self.store = store

    def resolve(self, request: DNSRecord, handler=None) -> DNSRecord:  # dnslib API
        return self.reply_for(request)

    def reply_for(self, request: DNSRecord) -> DNSRecord:
        reply = request.reply()
        reply.header.aa = 1
        reply.header.ra = 0
        domain = self.store.domain
        if not domain:
            reply.header.rcode = RCODE.SERVFAIL
            return reply
        if str(request.q.qname).rstrip(".").lower() != domain:
            reply.header.rcode = RCODE.NXDOMAIN
            return reply
        if request.q.qtype == QTYPE.AXFR:
            reply.header.rcode = RCODE.REFUSED
            return reply
        # Matching name: the handler attaches the A answer (if applicable)
        # while the state lock is held.
        return reply


class MirrorHandler(DNSHandler):
    """UDP-only handler that records an old-address answer after it is sent."""

    def handle(self) -> None:  # noqa: D401 - socketserver API
        self.protocol = "udp"
        data, connection = self.request
        try:
            self.server.logger.log_recv(self, data)
            request = DNSRecord.parse(data)
            self.server.logger.log_request(self, request)
            store: Store = self.server.store  # type: ignore[attr-defined]
            with store.answer_context() as lease:
                # Re-check right before building the packet: a scheduled
                # switch may have fallen due since the request arrived.
                lease.refresh()
                base = self.server.resolver.reply_for(request)
                answer = lease.answer
                wants_a = (
                    request.q.qtype == QTYPE.A
                    and base.header.rcode == RCODE.NOERROR
                    and answer is not None
                )
                if wants_a:
                    base.add_answer(
                        RR(
                            rname=request.q.qname,
                            rtype=QTYPE.A,
                            rclass=1,
                            ttl=answer.ttl,
                            rdata=A(answer.address),
                        )
                    )
                rdata = base.pack()
                # The real send happens here, inside the answer context, so
                # bookkeeping sees the post-send clock.
                connection.sendto(rdata, self.client_address)
                lease.mark_sent()
                self.server.logger.log_send(self, rdata)
                self.server.logger.log_reply(self, base)
        except Exception as exc:  # malformed packet, socket error, ...
            self.server.logger.log_error(self, exc)
            try:
                request = DNSRecord.parse(data)
                error = request.reply()
                error.header.rcode = RCODE.SERVFAIL
                connection.sendto(error.pack(), self.client_address)
            except Exception:
                pass


class _UDP(UDPServer):
    store: Store  # type: ignore[assignment]
    resolver: MirrorResolver  # type: ignore[assignment]


class DnsResponder:
    """Background UDP server bound to ``host:port``."""

    def __init__(
        self,
        store: Store,
        host: str = "0.0.0.0",
        port: int = 5353,
        log: str = "-request,-reply",
    ) -> None:
        self.store = store
        self.host = host
        self.port = port
        self.log = log
        self.actual_port: Optional[int] = None
        self.thread: Optional[threading.Thread] = None
        self._server: Optional[DNSServer] = None

    # ------------------------------------------------------------------ #
    def start(self) -> None:
        logger = DNSLogger(log=self.log, prefix=True)
        server = DNSServer(
            MirrorResolver(self.store),
            address=self.host,
            port=self.port,
            tcp=False,
            logger=logger,
            handler=MirrorHandler,
            server=_UDP,
        )
        server.server.store = self.store  # type: ignore[attr-defined]
        self._server = server
        self.thread = threading.Thread(
            target=server.server.serve_forever,
            name="dns-udp",
            daemon=True,
        )
        self.thread.start()
        self.actual_port = server.server.socket.getsockname()[1]
        log.info(
            "DNS responder listening on %s:%s/udp", self.host, self.actual_port
        )

    def stop(self) -> None:
        if self._server is not None:
            self._server.server.shutdown()
            self._server.server.server_close()
            if self.thread is not None:
                self.thread.join(timeout=5)
            self._server = None
            self.thread = None

    # ------------------------------------------------------------------ #
    def query(
        self, name: str, qtype: int = QTYPE.A, timeout: float = 2.0
    ) -> Optional[DNSRecord]:
        """Send one query to this responder (health checks and tests)."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(timeout)
        try:
            wire = DNSRecord.question(name, qtype=QTYPE[qtype]).pack()
            sock.sendto(wire, ("127.0.0.1", self.actual_port or self.port))
            data, _ = sock.recvfrom(4096)
            return DNSRecord.parse(data)
        except (socket.timeout, OSError):
            return None
        finally:
            sock.close()


def answer_of(reply: Optional[DNSRecord]) -> Optional[Tuple[str, int]]:
    """Return ``(address, ttl)`` from the first A record, else ``None``."""
    if reply is None:
        return None
    for rr in reply.rr:
        if rr.rtype == QTYPE.A:
            return str(rr.rdata), int(rr.ttl)
    return None
