# pointsman design

Status: **in progress**. Milestones 1 to 6 are built and released. It has not run in
production, and its throughput on `aarch64` is not measured.

A single binary that receives CloudEvents over HTTP, routes them by their attributes and
delivers them. Where reliability conflicts with speed or footprint, reliability wins.

**Assumes:** up to 10,000 events/s, under 64 KiB each, no ordering, one node with a persistent
disk.

**Guarantees:** an event answered `202` reaches every matched destination or its dead-letter
file, unless the config says to discard it (`on_failure: drop`, or a dead-letter size limit).
Delivery is at least once, so receivers deduplicate on `source` + `id`. Losing the disk loses
events.

## Flow

```
HTTP -> validate -> match -> append to log -> fsync -> 202
                                  |
                   one worker per destination, each with its own
                   cursor, concurrency limit, retries and dead-letter file
```

## Ingest

`POST /events`, CloudEvents 1.0 in binary or structured (JSON) mode, no batches yet. `data` is
never interpreted, and is stored as received.

| Status | When |
|---|---|
| `202` | stored |
| `400` / `401` / `413` | invalid / bad token / too large |
| `403` | no policy lets the sender send this event |
| `404` / `405` / `408` | other path / not `POST` / body not sent within 30 s |
| `422` | no route matched |
| `429` | ingest queue full, or the tenant has reached one of its limits |
| `503` | disk limit reached, shutting down, or no usable permissions yet |

## Routing

- All attributes in `match` must match, exactly or with `*`.
- An event goes to every destination of every matching route, once each.
- A `fallback` route applies only when nothing else matches.
- Destinations are resolved at ingest, so config changes don't reroute accepted events.

## Permissions

With a `stationmaster` section, a sender signs a token with its own key, and a policy has to allow
`pointsman:SendEvent`. The [design](https://marshalyard.github.io/docs/design/stationmaster.html) covers how.

- The sender is checked before the body is read. Whether it may send is decided after, with the `type` and
  `source` that the event is stored and routed with, and before any route is looked up.
- The resource is `pointsman:<tenant>:events`.
- Decisions use a copy of the policies, so nothing waits for stationmaster.
- A destination with `sign_for: roundhouse` gets a new token for each attempt, valid for 60 seconds. Its
  caller is `pointsman:<tenant>:destination/<name>`. This is a choice for each destination, because whoever
  receives the token could use it on roundhouse.
- The older single token is still accepted while it is configured, and counted. It says nothing of who sends,
  so it is only good for the tenant `default`.

## Tenants

Tenants share the process and the log, as
[ADR 11](https://marshalyard.github.io/docs/adr/0011-shared-pointsman.html) decided, because writing
together is what makes the log fast. Each has its own destinations and routes, and an event only meets
those of its tenant.

- **On disk,** a record names its tenant, and its destinations as `shop/resize`. Records of the tenant `default`
  look as before. An older version refuses to start on events of other tenants, rather than lose them.
- **Limits** are on disk space, waiting events, events per second and destinations. An event over a limit is
  refused with `429`. What was accepted is never dropped because of a limit.
- **What counts:** events in the log that some destination of the tenant has not passed, its retry journals and
  its dead letters. An event may count twice for a moment, while it moves from one to another.
- The rate is only counted for events that the sender may send, so that strangers cannot use it up.

**A receiver that hangs** needed more than limits. The log frees space only behind the slowest destination, so
one tenant's could keep every tenant's events on disk. With more than one tenant, a destination that
has been a segment behind and busy for a second is therefore set aside: its waiting events move to its
own journal, where they count for its tenant. They are written twice. An attempt that is under way still
holds the log, for as long as the destination's `timeout`, so keep that short.

**Still shared:** connections, the queue for writing, and one crash. Each destination also still reads the whole
log, so the cost grows with the events of all tenants.

**A deleted tenant.** stationmaster tells pointsman, for good, which tenants were
[deleted](https://marshalyard.github.io/docs/design/tenant-deletion.html). Their destinations leave the config that is
served, whatever says it, and their journals, dead letters and cursors are removed without delivering anything. Their
records stay in the log until its segments are pruned, and are never delivered, also after a restart. Events for such
a tenant get `404`.

## Storage

Append-only segment files.

- Records carry CRC32C checksums. Concurrent writes share one `fsync` (group commit).
- A failed write or `fsync` exits the process: the data may already be lost.
- The first record written after each sync is marked. On recovery, damage with no mark after it
  is in unconfirmed writes: it is cut off, with a warning. Damage with a mark after it, in an
  older segment, or a missing segment stops startup. So disk damage to the newest synced writes
  is cut off too, not reported as corruption.
- Each segment has a random salt in its checksums, so an event's contents can't pose as a record.
- One process at a time: the directory is locked.
- Each destination saves a cursor atomically. A segment is deleted once all cursors pass it.
- `durability: interval` syncs every 100 ms. It is faster, but a power failure can lose
  acknowledged events.

## Delivery

| Result | Action |
|---|---|
| `2xx` | done |
| `408`, `429`, `5xx`, timeout, connection error | retry with backoff and jitter, honouring `Retry-After` |
| anything else (redirects are not followed) | give up |

Giving up, then or after `max_attempts`, means dead-lettering the event, or dropping it with
`on_failure: drop`.

- The wait doubles from `backoff` up to `max_backoff`, then is shortened at random by up to
  half. A longer `Retry-After` is honoured, up to an hour.
- With the defaults, 25 attempts span about an hour (39 to 79 minutes, with the random
  shortening). A longer outage dead-letters events, and nothing replays them yet.
- A waiting event moves to the destination's retry journal, so one failure doesn't pin old
  segments.
- A dead letter is one line of JSON in `dead/<destination>.jsonl`: time, reason, attempts,
  content mode, attributes and the body in base64.
- Retry journals and dead letters count towards `max_disk`.
- `dead_letter_max_size` (per destination or under `defaults`, unset by default)
  limits a destination's dead letters, so one broken receiver can't take the space they all
  share. The letters are kept in two files of up to half the limit each: `<destination>.jsonl`
  and `<destination>.old.jsonl`. When the first is full it replaces the second, **discarding the
  oldest letters**, and the number discarded is logged and counted in `/metrics`. A limit under
  four times `max_event_size` is rejected. A letter bigger than half the limit, which large
  headers can make, gets a file to itself. A limit lowered by a reload takes effect as the files
  turn over. It does not limit the log or retry journals.
- Cursors are saved every 200 ms, so a crash re-sends what was delivered since.
- Startup is refused if a destination with pending events is missing from the config;
  `--drop-removed` starts anyway and dead-letters them.
- HTTPS destinations are checked against the system's certificates, or `SSL_CERT_FILE`.

## Configuration

Everything has a default. Unknown keys stop startup, `pointsman check` validates a file, and
`${NAME}` reads the environment and `${file:/path}` reads a file.

```yaml
server:
  listen: 0.0.0.0:8080
  max_event_size: 64KiB
  auth: { bearer_token: "${INGEST_TOKEN}" }
storage:
  path: /var/lib/pointsman
  max_disk: 2GiB
  durability: fsync          # or: interval
  group_commit_wait: 2ms
defaults:                    # per destination, overridable
  concurrency: 32
  timeout: 5s
  retry: { max_attempts: 25, backoff: 500ms, max_backoff: 5m }
  on_failure: dead_letter    # or: drop
destinations:
  billing: { url: "http://billing:8000/events" }
  audit:
    url: https://audit.internal/events
    concurrency: 4
    headers: { Authorization: "Bearer ${AUDIT_TOKEN}" }
routes:
  - match: { type: "order.*", source: "/shop" }
    to: [billing, audit]
  - match: {}
    to: [audit]
    fallback: true
```

No scripting or transform plugins. Heavy extras become optional build features.

## Destinations from signalbox

With a `signalbox` section, destinations and routes are items that pointsman follows over the connection that
[telegraph](https://github.com/marshalyard/telegraph) keeps, one `subscription` each: a destination **together with
what it matches**, so that it is right or wrong as a whole. The fields are those of a destination in the file, and
`match`, which can be a list. Nothing in an item is filled in from the environment or from files.

- **Delivery starts once all are known.** Added one by one after it, each would begin with new events and pass the
  ones that waited for it.
- **Removal is one step for the sender and two inside:** the routes go at once, and the destination once nothing
  waits for it. Until then pointsman reports that it is still working on it.
- Each change is a reload, with its checks. The limit on open files refuses a subscription that does not fit.

## Reload

`SIGHUP` reloads the config. With `server.watch_config: true`, so does a change to the file,
once it has read the same for a second.

- The new file passes the same validation as `check`, then replaces the old one atomically. If
  it is invalid, the old config stays and the problem is logged, and counted in `/metrics` once
  that exists. Nothing is ever partly applied.
- `server.listen`, `stationmaster` and `storage`, except `max_disk`, need a restart. A reload that changes them is
  rejected.
- A request is checked against the config it arrived under, and routed by the one current when
  it is stored. Deliveries in progress finish on the old config.
- Accepted events keep their destinations. A changed URL or header applies to those still
  pending, a retry already scheduled keeps its time, and a new destination gets only new events.
- Removing (or renaming) a destination takes two reloads: first remove the routes to it and let
  it drain, then remove it. A reload is rejected if it removes a destination that the current
  routes name, or that has pending events, including ones awaiting retry. Its dead letters stay.
- Only the config file is watched. The environment of a running process can't change, so rotate
  secrets with `${file:...}` and send `SIGHUP`.

## Operating

- `GET /healthz` answers while the process runs. `GET /readyz` is `503` when there may be no room
  on disk for the next event, and until signalbox has said where events go.
- `GET /metrics`, in the Prometheus format: requests by status, delivery attempts by result,
  dead-lettered and dropped events, discarded dead letters, retries pending, records unread, disk used and reloads.
- These three need no token and are served on the same address as `/events`, so limit who can
  reach it.
- On `SIGTERM` or `SIGINT` it stops accepting, finishes requests and deliveries in progress,
  saves cursors and exits. After 25 seconds, or a second signal, it exits anyway, and what was
  unfinished is sent again on the next start.
- The `traceparent` and `tracestate` headers of a request are stored and sent with the event. With
  [tracing](#tracing) turned on, pointsman also records spans.

## Usage

What each tenant used ([observability](https://marshalyard.github.io/docs/architecture/observability.html))
is already counted, for pointsman as a whole and per destination, in `/metrics`: events received
(`pointsman_ingest_requests_total` with `status="202"`), delivered
(`pointsman_deliveries_total` with `result="delivered"`) and dead-lettered
(`pointsman_dead_lettered_total`). They are labelled by `tenant`, as are its disk use and waiting events
(`pointsman_tenant_disk_used_bytes`, `pointsman_tenant_waiting_events`). How usage is collected and kept is
for the control plane's design, which decides whether it reads these counters or receives events.

## Tracing

Off unless `tracing.endpoint` is set, and then pointsman sends spans to an OpenTelemetry
collector, so that one event can be followed from the request that sent it to the receivers it
reached.

```yaml
tracing:
  endpoint: http://collector:4318/v1/traces   # unset: off
  sample: 0.1                                  # the share of new traces to record
  headers: { Authorization: "Bearer ${OTEL_TOKEN}" }
```

**Context.** A valid `traceparent` on a request continues its trace and its sampling choice. With
none, or an invalid one, pointsman starts a trace and records it with probability `sample`. While
tracing is on, the event is stored with a `traceparent` naming its own ingest span, in the same
trace, so that deliveries are its children even after a restart. With tracing off nothing
changes: the headers are stored and sent as they came.

**Spans**, recorded only for sampled traces:

| Span | Kind | Covers | Attributes |
|---|---|---|---|
| `POST /events` | server | the request, until the answer, including the `fsync` | `http.response.status_code`, `cloudevents.event.id`, `cloudevents.event.type` |
| `deliver <destination>` | client | one attempt | `pointsman.destination`, `pointsman.attempt`, `http.response.status_code` when there was an answer |

A request that is refused, has no matching route, or is abandoned by its client still gets its
span, with an error status.
A failed attempt has an error status with the reason. Every attempt is its own span, so retries
appear as siblings under the ingest span.

**Passing it on.** Each attempt sends a `traceparent` naming its own span, with the stored
`tracestate`, so that a receiver that traces continues the trace. A request that was not sampled
is passed on with the sampled flag clear. In structured mode, the `traceparent` attribute inside
the JSON is sent unchanged; the header is the one that continues the trace.

**Sending.** Spans are queued in memory, up to 2,048, and sent as OTLP over HTTP with JSON
(`application/json`) in batches of up to 512, or every 5 seconds. Neither queueing nor a slow or
broken collector delays ingest or delivery: a full queue, or a batch that could not be sent,
drops its spans. Both are counted in `pointsman_spans_total` with `result="exported"` or
`"dropped"`, and a failing collector is logged once until it recovers. On shutdown it tries to
send what is queued, within the 25 seconds.

**Logs.** A line about one event, such as it being dead-lettered or dropped, ends with
`trace_id=<32 hex digits>` when the event has a trace, sampled or not.

**Reload.** `tracing` needs a restart, as `server.listen` does.

**Left out.** Metrics and logs over OpenTelemetry, gRPC and protobuf, baggage, and adding to
`tracestate`. JSON over HTTP needs no new dependency, which keeps the binary small. Ids come from
the operating system's randomness through the standard library, as the segment salt does, and
are not meant to be unguessable.

## Implementation

Rust, Tokio, hyper, rustls; a static binary with few dependencies. Inbound TLS is left to a
proxy.

The container image holds the binary, built against musl, on a base with only certificates and a
user. It runs without root. The binary is 7.2 MB, the image 16 MB unpacked, and an idle container
uses 2.3 MiB of memory (`x86_64`, version 0.2.2). CI builds and tests it on `x86_64` and
`aarch64`, and each release pulls the published image and tests it the same way, on both. Its
throughput is measured below, and is lower than a glibc build's at low concurrency.

Checking permissions needs Cedar, which makes the binary 13.8 MB when built as before. With full link-time
optimisation and without symbols it is 8.2 MB. It uses 10 MB of memory when idle, or 7 MB without a `stationmaster` section. A checked event
takes about 0.17 ms of CPU time, and 0.04 ms without. These are for an `x86_64` Mac; Linux and ARM are not
measured yet.

**Targets:** binary under 10 MB and idle memory under 20 MB, and 10,000
durable 1 KiB events/s on one SSD.

Measured on macOS first, then on Linux; the Linux figures follow the macOS ones.

The log alone, without HTTP (`cargo bench --bench log`; 2015 iMac, internal PCIe SSD, macOS,
where each sync is a full flush to the drive):

| Concurrent writers | 1 | 32 | 256 | 1024 |
|---|---|---|---|---|
| `fsync`, events/s | 80 | 1,900 | 17,200 | 41,000 |
| `fsync`, p99 ms | 18 | 53 | 23 | 47 |
| `interval`, events/s | 31,000 | 76,000 | 129,000 | 75,000 |

Over HTTP on the same machine, clients and server sharing four cores, `fsync`
(`cargo bench --bench http`):

| Clients | 1 | 64 | 256 | 1024 |
|---|---|---|---|---|
| events/s | 69 | 3,900 | 13,000 | 26,500 |
| p99 ms | 21 | 24 | 38 | 79 |

So the durable target needs a couple of hundred requests in flight on this machine. The release
binary is 5.9 MB and uses under 8 MB of memory when idle, with delivery and TLS built in.

**On Linux** (ext4 on a client NVMe drive, an i7-8550U laptop with four cores, on battery with the
`powersave` governor, version 0.2.2; the clients share the machine; median of three runs). `glibc`
is a normal build, and `musl` is the build in the container image, run in its build image:

| Log alone, `fsync` | 1 | 32 | 256 | 1024 |
|---|---|---|---|---|
| glibc, events/s | 203 | 5,854 | 33,871 | 58,933 |
| musl, events/s | 194 | 5,182 | 16,268 | 31,362 |
| glibc, p99 ms | 5 | 6 | 22 | 53 |
| musl, p99 ms | 6 | 8 | 30 | 77 |

| Over HTTP, `fsync`: clients | 1 | 64 | 256 | 1024 |
|---|---|---|---|---|
| glibc, events/s | 182 | 9,797 | 19,062 | 41,908 |
| musl, events/s | 184 | 6,513 | 18,305 | 34,478 |
| glibc, p99 ms | 6 | 16 | 28 | 76 |
| musl, p99 ms | 6 | 23 | 37 | 117 |

With `durability: interval` the log alone does 23,000 to 63,000 events/s on glibc and 24,000 to
49,000 on musl. Run to run, the figures varied by up to 2 times at the same setting, so read them
as orders of magnitude.

**What it shows.** Both builds pass 10,000 durable events/s with 256 clients (musl's worst run was
11,800, glibc's 12,700) and fall short with 64 or fewer, as on macOS: one writer is limited to
about 200 events/s by the drive's flush time, so the target needs hundreds of requests in flight.
musl is about a third slower at 64 clients and a fifth at 1,024, and about half as fast as glibc in
the log alone at high concurrency, which points at its memory allocator. A different allocator would
close the gap, and is not done: it would be a new dependency.

**Not measured:** `aarch64`, including a Raspberry Pi, and power loss. A drive that does not honour
a flush would make every figure here too high.

**Open files.** Running out of files would stop the log or a delivery, which stops the process. So what
the limit allows is shared at the start (Linux only; read from `/proc/self/limits`):

- 64 files are for the log and the rest of the process.
- A destination needs its `concurrency` and 8 more. Together they get at least half of what is left, so that
  a reload can add some.
- Connections get the rest: 4,096 at most, and at least 16. Further ones wait in the operating system's
  queue. pointsman says at the start when the limit has lowered the number.

Destinations that do not fit are refused, with the reason: at the start, by `check`, and by a reload. The
number of connections cannot change while it runs, so a reload may be refused although the same config fits
after a restart; the reason says so. There is no fixed number of destinations, as it depends on their
`concurrency`. With a limit of 1,024 and the default of 32, 23 fit at the start, and a reload can go up to 12 if
there were fewer.

A burst of new connections can overflow the listen queue, which the operating system caps
(`somaxconn`, 128 by default on macOS).

**Testing:** kill under load and check nothing acknowledged is lost; corrupt segments; inject
disk errors. Killing a process does not test power loss.

## Milestones

1. Config, validation, matching, `check`, with the config swappable from the start
2. Log, crash tests, first benchmark
3. HTTP ingest
4. Delivery, retries, dead-letter
5. Reload, metrics, shutdown, dead-letter size limit, Docker image
6. Tracing, and the usage counters named above (built)

Later, if asked for: dead-letter replay, brokers, a PostgreSQL outbox source,
ordering.

## Why our own log

It needs only append and cursors, while SQLite adds a C dependency and more work per event, and
redb is a general store. Crash recovery is then ours to get right, so storage sits behind an
interface with SQLite as the fallback.
