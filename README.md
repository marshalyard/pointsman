# pointsman

Part of [marshalyard](https://github.com/marshalyard), a small modular serverless platform.

A small, config-driven [CloudEvents](https://cloudevents.io) router in a single binary: no
Kubernetes, no sidecar.

> **Status: early.** Events are received, stored, delivered and traced, and releases are
> published, but it has not run in production anywhere.

```sh
export INGEST_TOKEN=secret AUDIT_TOKEN=secret
cargo run -- check pointsman.example.yaml
cargo run -- run my-config.yaml   # set storage.path to a directory you can write to

curl -i http://localhost:8080/events \
  -H "authorization: Bearer $INGEST_TOKEN" \
  -H 'ce-specversion: 1.0' -H 'ce-id: 1' -H 'ce-source: /shop' -H 'ce-type: order.created' \
  -H 'content-type: application/json' -d '{"total": 5}'
```

## Run it in a container

The image is published for x86_64 and aarch64 (such as a Raspberry Pi) to the GitHub container
registry. Binaries for both are on the [releases page](https://github.com/marshalyard/pointsman/releases).

```sh
docker run -p 8080:8080 --stop-timeout 30 \
  -v "$PWD/my-config.yaml:/etc/pointsman/config.yaml:ro" \
  -v pointsman-data:/var/lib/pointsman \
  ghcr.io/marshalyard/pointsman:0.1
```

To build it yourself, run `docker build -t pointsman .` and use `pointsman` as the image name.

Every merge into `main` is released: the version comes from the pull request title
([ADR 8](https://marshalyard.github.io/docs/adr/0008-tag-every-merge.html)), and `latest` is the
newest.

- Keep `storage.path` at its default, `/var/lib/pointsman`, and mount a volume there, or events
  are lost with the container.
- It runs as user 65532, which must be able to read the config file.
- Pass the variables your config names with `-e`.
- A container often starts with 1,024 as its limit on open files. pointsman then serves fewer
  than its 4,096 connections at once and says so when it starts, and 23 destinations with the default
  `concurrency` are the most it takes. For more of either, raise the limit with
  `--ulimit nofile=65536`.
- `pointsman check` compares the destinations with the limit where it runs. Run it with the same limit as
  pointsman itself, or it may refuse what would fit.
- Stopping can take 25 seconds, so allow more than Docker's default of 10.
- Reload with `docker kill -s HUP <container>`. For `watch_config`, mount the config's directory
  rather than the file, so that a replaced file is seen.

A pointsman is the person who switches the rail points to send each train down the right track.

The full proposal is in [docs/design.md](docs/design.md).

## First version

- Receive CloudEvents over HTTP.
- Filter them on their attributes, such as `type` and `source`.
- Forward them over HTTP to the matching destinations.
- Deliver **at least once**: accept an event only after it is stored in a local queue on disk,
  retry failed deliveries, and keep those that never succeed in a dead-letter file.

**Change the config without restarting:** send `SIGHUP`, or set `server.watch_config: true` to
apply changes to the file as they are saved. A config that is invalid or would strand events is
refused, and the old one stays. To start before there is anything to deliver to, write `destinations: {}` and
`routes: []`; leaving them out is an error, so that a file emptied by accident changes nothing.

**Watch it:** `/healthz`, `/readyz` and Prometheus `/metrics` are served next to `/events`,
without a token, so limit who can reach that address. `SIGTERM` stops it cleanly.

**Watch the retry settings:** by default an event is given up on after 25 attempts, which span
about an hour. Raise `retry.max_attempts` to ride out longer outages. Events given up on are
written to `dead/<destination>.jsonl`, and nothing replays them yet. These files grow until
`max_disk` is reached unless you set `dead_letter_max_size`, which **discards the oldest** to
stay under it.

A sketch of the configuration (see [pointsman.example.yaml](pointsman.example.yaml)):

```yaml
routes:
  - match: { type: "order.*", source: "/shop" }
    to: [billing]
```

## Who may send

Without `stationmaster` in the config, anyone who can reach pointsman can send events. A token in
`server.auth` limits that to those who have it.

With it, [stationmaster](https://github.com/marshalyard/stationmaster) decides about each sender:

1. Set `stationmaster.url`, and `stationmaster.public_key` to the key that stationmaster prints when
   it starts.
2. Start pointsman. It prints `stationmaster::component/pointsman has the public key …`.
3. Register that key with `stationmaster apply`, as a
   [`Component`](https://github.com/marshalyard/stationmaster#connecting-a-component).
4. Give senders a policy that allows `pointsman:SendEvent` on `pointsman:default:events`. It can have
   the conditions `event.type` and `event.source`. A route of
   [gatehouse](https://github.com/marshalyard/gatehouse#answered-later) needs none for the events of its own tenant.

A sender signs a token with its own key and sends it as `Marshalyard-Token`, or as
`Authorization: Bearer`. It is not stored or passed on. The answer is `401` if the token is missing or not
valid, `403` if no policy allows the event, and `503` if the sender should try again, such as before the
first permissions have arrived.

**Calling functions.** Set `sign_for: roundhouse` on a destination that is a function in
[roundhouse](https://github.com/marshalyard/roundhouse). Each delivery then says which destination it is
for, and needs no policy and no shared token. Never set it for an address outside your installation:
whoever receives the token can call your functions for a minute.

- **It goes on while stationmaster is down,** with its copy of the permissions, which has no age limit
  unless you set `max_age`.
- **To move over step by step,** keep `server.auth`. The old token still lets anyone in who has it. Remove
  it once `pointsman_old_token_requests_total` stands still.
- `storage.path` now also holds pointsman's private key, `identity.key`. If it is lost, register the new
  one.
- A change of `stationmaster` needs a restart.

## Tenants

Several tenants can share one pointsman. Each has its own destinations, routes and limits, under
`tenants` in the config:

```yaml
tenants:
  shop:
    limits: { max_disk: 200MiB, max_waiting: 10000, events_per_second: 50 }
    destinations:
      resize: { url: "http://roundhouse:8090/tenants/shop/functions/resize", sign_for: roundhouse }
    routes:
      - match: { type: "image.*" }
        to: [resize]
```

- Events for `shop` are sent to `/tenants/shop/events`, and only reach its own destinations. What is
  outside of `tenants` belongs to the tenant `default`, at `/events`.
- A sender needs a policy that allows `pointsman:SendEvent` on `pointsman:shop:events`. This is why tenants
  need `stationmaster`. The old token only works for `default`.
- **A tenant that reaches a limit gets `429`,** and the others notice nothing. `pointsman_limited_total`
  counts it.
- Once there are tenants, none may use more than half of `storage.max_disk`, unless its own `max_disk` says
  otherwise. Dead letters count too, so a tenant whose events keep failing fills up until someone removes
  them, or `dead_letter_max_size` does.
- Files on disk are called `shop@resize`.
- Connections and the queue for writing are still shared. Set `events_per_second` for a tenant that you do not
  trust to keep to its share.
- **A tenant that stationmaster says was deleted is thrown away:** what waits for its destinations, their retries and
  dead letters, **without delivering**, and then the destinations. Its events get `404` from then on, also if the file
  still has it; remove it there yourself. Events stay in the log until their part of it goes, and are never delivered.

## With signalbox

[signalbox](https://github.com/marshalyard/signalbox) can say where events go, in place of the config:

```yaml
signalbox:
  url: https://signalbox:8050
  public_key: "77ab…"            # what signalbox writes to its log when it starts
```

It needs the `stationmaster` section, and pointsman signs in with the same key. `destinations`, `routes` and
`tenants` then cannot be in the file. Each **subscription** of signalbox is one destination, with what it matches.

- **Until a new pointsman knows them all, it answers `503`,** so that no event is accepted and matched to nothing.
  After a restart it starts from its copy, `signalbox.json` in `storage.path`, also while signalbox is down.
- **A tenant is there while it has a subscription.** Before that, its events get `404`.
- **A subscription that is removed matches nothing at once,** and goes when nothing waits for it. With the default
  retries, one whose receiver keeps failing can take over an hour.
- **What cannot run is refused,** with the reason, and everything else goes on.
- **Events that waited for a destination of the file** go to the subscription of the same name. If some wait for one
  that signalbox does not have, pointsman stops and says so. Add it, or start once with `--drop-removed`.
- A change of the config file needs a restart.
- **signalbox is told how pointsman is,** as `/readyz` says and with the version, every 15 s. `yard status` shows it, so
  it can be up to 15 s behind.
- **And what was used:** the events each tenant had accepted, and for each subscription the deliveries, failed attempts
  and dead letters. `yard usage` shows it. What was not told before a crash, at most 15 s of it, is lost, so this is not
  for billing.

## Tracing

Off unless `tracing.endpoint` names an OpenTelemetry collector that takes OTLP over HTTP with JSON
(port 4318 by default):

```yaml
tracing:
  endpoint: http://collector:4318/v1/traces
  sample: 0.1   # the share of new traces recorded; a caller's choice is kept
```

Each request and each delivery attempt is a span, and each attempt passes its own `traceparent` to
the destination. It never slows ingest or delivery: if the collector is down or slow, spans are
dropped and counted in `pointsman_spans_total`. Changing `tracing` needs a restart. Log lines about
one event end with `trace_id=…`. The design is in [docs/design.md](docs/design.md#tracing).

## Logs

With `logbook:` set, what pointsman says on standard error goes to [logbook](https://github.com/marshalyard/logbook)
too. A line about a delivery is about its destination, `pointsman:<tenant>:destination/<name>`, so those whom a policy
lets can read it there.

```yaml
logbook: { url: http://logbook:8030 }
```

With stationmaster, pointsman signs the lines as itself. A change of `logbook` needs a restart.

## Later, only if asked for

Message brokers as destinations, a PostgreSQL outbox as a source, and ordering by key. Until
then, **events are delivered in no guaranteed order**.

## Not goals

Storing events for replay, transforming payloads, and workflow orchestration.

## Contributing

A change is two pull requests that link to each other: one here, with its tests and documents, and
one in [marshalyard/docs](https://github.com/marshalyard/docs) that adds an entry to
`src/changes/pointsman.md`. Put the docs link in the description here; CI checks for it.

Using Claude Code is optional. To have it follow these steps, trust the folder, then run once:

```sh
claude plugin install marshalyard@marshalyard --scope project
```

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
