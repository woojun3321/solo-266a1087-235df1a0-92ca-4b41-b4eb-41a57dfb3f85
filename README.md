# Mirror-site DNS switchover

An internal mirror site moves to a new IP address.  The usual safe procedure is
to **lower the DNS TTL first**, then **switch the address**, and finally wait
until the old address can no longer be handed out from any downstream DNS
cache.  This service offers those steps as a small FastAPI application, and
answers the mirror's name itself over UDP with `dnslib`.

```
POST /configure   publish <domain> -> <old_address> with the initial TTL
POST /ttl/lower   lower the TTL used for answers that still carry the old address
POST /switch      perform the (single) address switch
GET  /expiry      at the latest when is the old address out of every DNS cache?
```

Everything is persisted to a single JSON state file, so a restart keeps serving
the same answers and reports the same expiry instant.

## Quick start (docker compose)

```bash
docker compose up --build -d

curl -s localhost:8080/configure -H 'content-type: application/json' -d '{
  "domain": "mirror.corp.internal",
  "old_address": "10.0.0.10",
  "new_address": "10.0.0.20",
  "ttl": 3600
}'

# Lower the TTL for old-address answers.  The long tier is deactivated now, so
# its cached answers are accounted for as expiring 3600 s from this point.
curl -s localhost:8080/ttl/lower -H 'content-type: application/json' -d '{"ttl": 30}'

# Ask a resolver to re-resolve during the switch:
dig @127.0.0.1 -p 5353 mirror.corp.internal A

# Flip the address.  From now on only the new configuration is answered.
curl -s localhost:8080/switch -H 'content-type: application/json' -d '{}'

# When is the old address gone from all caches?
curl -s localhost:8080/expiry | jq '{expires_at_iso, expires_in, ttl_tiers}'
```

`docker-compose.yml` publishes the API on `8080/tcp` and the DNS responder on
`5353/udp`; both are configurable (see `environment:` in the compose file).  For
a real resolver point the zone / forwarder for the mirror name at the container
and publish port `53/udp` instead.  The state file lives in the `mirror-data`
volume.

Compose seed variables (`DOMAIN`, `OLD_ADDRESS`, `NEW_ADDRESS`, `INITIAL_TTL`)
are applied only when the state volume is still empty, which makes a fresh
deployment self-configuring without overwriting a running switchover.

## Local development

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q
uvicorn app.main:app --port 8080        # DNS on udp/5353
```

## HTTP API

### `POST /configure`

```json
{
  "domain": "mirror.corp.internal",
  "old_address": "10.0.0.10",
  "new_address": "10.0.0.20",
  "ttl": 3600,
  "new_ttl": 300
}
```

`new_address` may be omitted and supplied to `/switch` instead.  Configuration
is accepted only while no DNS answer has been served yet and no switch has been
requested (exact re-application is idempotent); this guarantees the recorded
timing history can never be invalidated.  `409` otherwise, `422` for invalid
input.

### `POST /ttl/lower` — `{"ttl": 30}`

Must not be higher than the TTL currently in use for old answers (a value equal
to the current one is a no-op).  Takes effect for the very next answer: every
subsequent answer with the old address uses the new TTL, and the previously
served, longer TTL keeps its own deactivation instant.

### `POST /switch`

```json
{"new_address": "10.0.0.20", "new_ttl": 300, "delay_seconds": 0}
```

`new_address`/`new_ttl` are optional overrides of the configuration.  With a
positive `delay_seconds` the switch is *scheduled*: DNS keeps answering from
the old configuration until the instant is reached, then only the new
configuration is used.  Exactly **one** address switch is supported; a second
call returns `409`.

### `GET /expiry`

The operationally relevant fields:

| field | meaning |
| --- | --- |
| `phase` | `initial`, `switching` or `switched` |
| `final` | `true` once the switch is effective and the answer is frozen |
| `old_address_expires_at` | epoch seconds of the latest instant any resolver may still hand out the old address |
| `expires_at_iso` | the same in ISO-8601 UTC |
| `expires_in` | seconds remaining |
| `last_old_answer_at` | last observed send of an old-address answer |
| `ttl_tiers` | per-TTL bookkeeping (activation, deactivation, last send, expiry) |

Before the switch is effective the value is a conservative lower bound ("if the
old address stopped being served right now"); after the switch it is frozen and
identical across restarts.

### Other endpoints

* `GET /status` — like `/expiry` plus the DNS listener information.
* `GET /resolve` — what the UDP responder currently answers (address/TTL/rcode).
* `POST /ttl/new` — set the TTL used after the switch, before the switch.
* `POST /tick` — force the maintenance pass (a scheduled switch becomes
  effective even without traffic; a background ticker also runs every 200 ms).
* `GET /health`, `POST /reset` (lab use only).

## DNS responder

One name, `A` records, UDP only.  Other names are `NXDOMAIN`, other types for the
name are `NOERROR` with an empty answer section; `AXFR` is refused.  During the
whole transition queries are answered normally, and after the switch takes
effect every answer uses the new configuration only.

## How the expiry instant is computed

Answers are grouped into **TTL tiers**.  A tier starts when a TTL begins being
served and is *deactivated* when the service stops serving it — either because
the operator lowers the TTL, or because the switch becomes effective.  An answer
served with tier `T` can be cached until

```
deactivated_at(T) + T
```

and the reported answer is the maximum of that over all tiers.  Using each
tier's deactivation instant is the conservative estimate the task calls for: a
tier stops being served at that instant, so every answer that ever carried its
TTL was sent no later.  This has the required properties:

* **Never earlier than the last old-address answer.**  Tiers are deactivated no
  earlier than their last send, so the answer is always at least
  `last_sent_at + ttl`; the tier deadline is additionally raised to
  `last_sent_at` if a send straddled the deactivation instant.
* **A retired long TTL is never re-timed.**  Lowering the TTL deactivates the
  long tier then and there.  The switch only deactivates the tier that is still
  active; earlier tiers keep their earlier instants.  Re-timing a stale long
  TTL from the switch instant would overstate the wait — and starting a fresh
  clock for it is exactly what the implementation avoids.
* **Answers are counted only once sent.**  The DNS handler holds the state lock
  from choosing the answer until the datagram has left, re-decides the answer
  just before packing (a scheduled switch that fell due is honoured), and
  records the send afterwards with the wall clock.  So no old-address answer
  escapes after the flip, and every recorded send instant is not earlier than
  the real one.

Because the deadline is derived from the persisted deactivation instants rather
than from per-send observations, it stays sound even if a send was recorded in
memory but the process crashed before that observation reached disk.  Per-tier
`last_sent_at` is still kept for reporting; the query path only updates memory,
and the background writer (nudged by the 200 ms ticker and by every operator
call) flushes those observations without ever blocking an answer.

## Durability

* All disk writes run on one dedicated **background writer thread**; the state
  lock only ever guards in-memory data and is never held across `fsync` /
  `os.replace`.  Consequently a slow or stalled disk cannot delay a UDP answer —
  DNS keeps answering from the current in-memory configuration while a write is
  still in flight.
* State changes (a TTL lowering, a scheduled switch) are published in memory
  immediately and the API call returns only once the writer has durably
  persisted them (temp file + `fsync` + atomic `os.replace`).  So an
  acknowledged change survives a restart even when the write finishes after the
  response was prepared.
* If a write fails, the API returns `500` naming the problem, but the new
  configuration stays active in memory and the writer keeps retrying in the
  background until the document reaches disk.  The previous on-disk document is
  untouched until an atomic replace succeeds.
* Answer statistics recorded while a write is running (or failing) stay in
  memory and are coalesced into the next flush round; nothing counted on the
  query path is lost.
* All deadline inputs are absolute UNIX epochs, so a restart — even a long one —
  reproduces the same expiry instant, including a switch that fell due while the
  process was down.

## Tests

`pytest -q` covers the timing rules (lowering, switching, no re-timing, the
"not before the last old answer" lower bound), restart persistence, failed-save
rollback, the DNS responder over a real UDP socket, and the HTTP API.
