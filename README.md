# piggygang-indexer

General-purpose NFT indexer + REST API for the Piggy collections — 2 fixed
Metaplex Token Metadata collections (Piggy SOL Gang, Piggy Girl Gang) and 1
dynamic Metaplex Core collection (PiggyGang), ~15–25k NFTs. DAS backfill +
live streaming → attributes, owners, full tx history. Designed so any other
collection can be added later (registry-driven) and consume the same API.
Foundation for PiggyGang Explorer and future apps.

## Architecture decisions (ALG-618)

Locked 2026-08-27. Pricing below was verified against live provider pages on
that date — re-check before renewing/upgrading plans; Helius repriced twice in
2026 alone.

### Language: Rust

Team standard (piggygang-services is a Rust workspace with the same
actix-web + sqlx stack this repo mirrors). Helius ships an official,
actively-maintained Rust SDK for the future gRPC path (`helius-laserstream`,
tonic-based). The TypeScript SDK (Rust-core NAPI) was the defensible
alternative but diverges from the services standard and had open DX issues
(types collapsing to `any`, Debian glibc binary problems) at decision time.

### Ingest transport: Helius Enhanced WebSockets now, LaserStream gRPC later

**Helius plan: Developer ($49/mo).** The headline finding: mainnet LaserStream
gRPC no longer requires the $999 Professional plan — since 2026-04-07 it is
included in **Business ($499/mo)**. That is still disproportionate for this
scale, so we start without LaserStream:

- **Primary mainnet transport: Enhanced WebSockets** (`transactionSubscribe`,
  `accountSubscribe`/`programSubscribe`). Included in Developer — confirmed:
  `transactionSubscribe` reached that tier on 2026-04-07, on the unified
  `wss://mainnet.helius-rpc.com`, with 150 connections and 1 000 subscriptions
  each. Since 2026-03 they run on LaserStream infrastructure: ordered delivery,
  multi-region. Metered at 20 credits/MB (~$100/TB) from the plan's 10M monthly
  credits — tight filters are essential.
  **They do not offer replay.** `fromSlot` is a LaserStream *gRPC* parameter;
  the WebSocket API exposes no replay and no resume (corrected 2026-09-03,
  ALG-623 — this record previously attributed gRPC's 24h window to the
  WebSocket transport). Gap recovery is therefore the durable cursor plus DAS
  reconciliation, not the transport.
- **Supplementary:** Helius webhooks (1 credit/event, up to 100k addresses,
  but 3-retries-then-lost delivery — never a source of truth) and DAS
  reconciliation sweeps (10 credits/call; a full ~25k-asset re-scan is ~250
  credits, so a 15-min cadence is ~720k credits/mo).
- **Devnet LaserStream gRPC is included in Developer** — the gRPC adapter can
  be developed and tested against devnet without a plan upgrade.

**Upgrade/fallback matrix** (all behind the same `crates/ingest` interface —
swapping transports is a config change plus an adapter, zero pipeline edits):

| Transport | Cost (2026-08-27) | Notes |
|---|---|---|
| Enhanced WebSockets (chosen) | in Developer $49/mo | ordered; JSON adapter; **no replay** — gaps are closed by DAS reconciliation |
| LaserStream gRPC | Business $499/mo | 10 concurrent conns; free trial via contact form; same Yellowstone wire protocol |
| Third-party Yellowstone gRPC | Triton PAYG $125 deposit + $0.08/GB; Chainstack ~$98/mo; Shyft $199/mo | wire-compatible URL+token swap; no Helius 24h replay |
| Webhooks + DAS sweep | ~free (fits even lower tiers) | weakest delivery guarantees; DAS sweep becomes source of truth |

**Replay caveats:** the 24h replay window is a **LaserStream gRPC** feature —
`fromSlot` on the `SubscribeRequest` — and even there it delivers
finalized-only data beyond ~20 minutes, with a disconnect mid-replay able to
skip slots (laserstream-sdk issue #115). On the WebSocket transport we actually
use there is no replay at all, so durable resume never trusts the transport in
the first place: the consumer persists `last_processed_slot` in `ingest_state`
and reconciles `(cursor, tip]` against DAS on every reconnect (ALG-623), with
the periodic sweep (ALG-624) as the standing safety net.

### Hosting + Postgres: Railway (EU West Metal, Amsterdam)

Not Vercel — the consumer is a persistent WebSocket/gRPC client, so it needs a
long-running host. Railway (Hobby, ~$15–25/mo all-in) was chosen over Fly.io
(~$7–12/mo) and a Hetzner VPS (~€6/mo) for the smoothest deploy DX
(push-to-deploy gated by CI and a healthcheck) at comparable cost. Amsterdam
matches Helius's recommended EU endpoints (ams/fra). Postgres is a Railway
service in the same project, reached over private networking (no egress fees);
its `DATABASE_URL` is injected by reference variable. Railway Postgres backups
are snapshots (daily/weekly/monthly), not PITR — acceptable because the entire
DB is rebuildable from chain via DAS backfill.

TLS policy: **rustls everywhere** (sqlx `runtime-tokio-rustls`, reqwest
`rustls-tls`, tungstenite `rustls-tls-webpki-roots`) — no libssl in the
runtime image, distroless-ready.

## Repository layout

```
config/              the ONLY home of on-chain addresses
  <cluster>/         one directory per cluster: mainnet-beta/, devnet/ (PIG-134)
    collections.toml   the collections/tokens registry seed — `seed` picks it by SOLANA_CLUSTER
    seeds/*.mints.json closed mint lists for Token Metadata collections without a certified collection
    raffles.toml       the raffles program id and deploy slot, or "not deployed"
  marketplaces.toml  marketplace program id → label; one file for every cluster
  programs.toml      the two programs the authority check decodes accounts of; one file for every cluster
openapi/
  v1.yaml            the frozen v1 API contract (ALG-620); redocly.yaml lints it
crates/
  config/      indexer-config — env config, fail-fast validation
  data-model/  indexer-data-model — Postgres migrations, registry, seed, ingest cursors, facet queries
  ingest/      indexer-ingest — transport-agnostic ingest interface + mock
services/
  admin/       indexer-admin — migrate | seed | bench
  api/         indexer-api — REST API (today: /health, /ready)
asset-backup/
  backup.py    PIG-217 — the one-off copy of the PSG and Piggy Gang files off third-party hosts
  manifests/   sha256 of every file in that backup; no binary reads them
authority-check/
  authority.py PIG-182 — who can sign a metadata update, per collection, read from the chain
  reports/     what it read, one file per cluster; `check --expect-unchanged` compares against it
```

`services/ingester` (ALG-623) is the third binary. The `api` service deliberately does not watch `config/**` or
`services/admin/**` — neither is part of the API image. The `admin` service
watches both, because the registry seed ships inside *its* image. The ingester
watches `config/*/raffles.toml` alone: `config/` ships in its image too, and
that is the one file it reads (PIG-149).

### The ingest abstraction

Everything downstream is written against `IngestSource` / `IngestEvent`
(`crates/ingest`); which wire events arrive on is an adapter detail. Key
contracts:

- **Normalized events, transport-neutral spec.** `SubscriptionSpec` compiles
  to one Yellowstone `SubscribeRequest` (gRPC) or per-entry WS subscribe
  calls. Events carry base58 strings and decoded bytes — adapters pay
  conversion at the edge, nothing downstream branches on transport.
- **`RawPayload` quarantine.** Transaction events keep the transport-native
  payload for classification, but only the ingest crate's own (future) decode
  module may look inside it. Pipeline code matching on `RawPayload` variants
  is a review error.
- **Consumer owns the durable cursor.** Adapters own reconnection; the
  consumer persists `last_processed_slot` only on `SlotCheckpoint` events and
  resumes with inclusive `ResumeFrom::Slot` → at-least-once delivery +
  signature-keyed idempotent upserts.
- **Live subscription updates** via a `watch::Receiver<SubscriptionSpec>` —
  adding a collection to the registry updates subscriptions without restart.
- **Errors are terminal.** `Ok` = data, `Status` = telemetry, `Err` = dead
  stream; restart policy belongs to the service, not the adapter.
- **Unfinished work is handed back.** A consumer that could not finish with a
  transaction, for a reason that is no reason to end the stream, calls
  `redeliver` before it polls again. A transport that keeps a copy (the webhook
  inbox) delivers it again later; one that keeps none (the WebSocket) says so.

`crates/ingest/tests/consumer_loop.rs` proves the crash/resume/redelivery
semantics against the mock through the public trait.

## Getting started

Prereqs: Rust via rustup (the pinned 1.90 toolchain auto-installs), Docker.

```sh
docker compose up -d                        # Postgres 17.6 on localhost:5433
cp .env.example .env                        # DATABASE_URL points at it, SOLANA_CLUSTER=mainnet-beta; fill HELIUS_API_KEY when needed
cargo run -p indexer-admin -- migrate       # apply migrations (the API also does this at boot)
cargo run -p indexer-admin -- seed          # this cluster's registry, config/<SOLANA_CLUSTER>/collections.toml (idempotent)
cargo run -p indexer-admin -- backfill      # DAS backfill (needs HELIUS_API_KEY; idempotent)
cargo run -p indexer-api
curl localhost:8080/health                  # liveness, no DB
curl localhost:8080/ready                   # readiness: DB ping → 200 / 503
```

Checks (same as CI; the DB tests need `DATABASE_URL`, and are `#[ignore]`d
so a plain `cargo test --workspace` stays green without Postgres):

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace -- --include-ignored
cargo run -p indexer-admin -- seed --expect-unchanged   # the seed is a no-op the second time
```

## Configuration

| Var | Required | Default | Notes |
|---|---|---|---|
| `PORT` | no | `8080` | injected by Railway |
| `HOST` | no | `::` | dual-stack bind; Railway private networking needs the IPv6 bind |
| `RUST_LOG` | no | `info` | never `trace` with a real key: tungstenite logs the WebSocket upgrade request, `?api-key=` included |
| `SOLANA_CLUSTER` | **every binary** | — (none) | `devnet` \| `mainnet-beta`, spelled exactly. The one variable with no default: see **Clusters** below. `/health` reports it |
| `SOLANA_RPC_URL` | ingester, `admin backfill` / `backfill-activity` | — | JSON-RPC + DAS, e.g. `https://mainnet.helius-rpc.com`. The bare endpoint — the key is appended from `HELIUS_API_KEY`. Never derived from the cluster; a hostname that names another cluster is a parse error, and its `getGenesisHash` is compared with the cluster's before anything is written |
| `SOLANA_WS_URL` | ingester (with `ws`) | — | Enhanced WebSockets, e.g. `wss://mainnet.helius-rpc.com`. Its own variable, same rules as `SOLANA_RPC_URL` |
| `HELIUS_API_KEY` | `admin backfill`, `ingester` | — | Helius Developer key. The admin CLI reads it only in the subcommand that needs it, so `migrate`/`seed` still run without one; the ingester requires it at boot |
| `DATABASE_URL` | api, admin | — | on Railway set to `${{Postgres.DATABASE_URL}}` (private network). The seed runs on the `admin` service; `DATABASE_PUBLIC_URL` is only for a workstation run |
| `DATABASE_MAX_CONNECTIONS` | no | `5` | pool size per process (Railway Postgres is shared by api, ingester, admin) |
| `DATABASE_CONNECT_TIMEOUT_SECS` | no | `5` | per-connection acquire timeout; boot retries connectivity for up to 60 s |
| `INGEST_TRANSPORTS` | no | `ws` | ingester only: which transports run — `ws`, `webhook`, or `ws,webhook` for a dual run. Retirement is this one value becoming `webhook`. An unknown member is a hard error, never a silently unrun transport |
| `HELIUS_WEBHOOK_SECRET` | ingester (with `webhook`), `admin webhook` | — | the **whole** `Authorization` header value Helius echoes on every delivery, set as the webhook's `authHeader` and compared verbatim. Helius offers no HMAC or signature scheme, so this is the entire authenticity check. On Railway, `admin` reads the ingester's by reference |
| `WEBHOOK_URL` | `admin webhook` | — | the public HTTPS endpoint to register. Registration only — the receiver never reads it |
| `HELIUS_WEBHOOK_API` | `admin webhook` | — | the management API host, `https://api-mainnet.helius-rpc.com` **on every cluster**: Helius manages webhooks per account and puts a webhook's cluster in its type (`raw` / `rawDevnet`, derived from `SOLANA_CLUSTER`), and `api-devnet` answers 404 for `/v0/webhooks`. So it is the one endpoint whose host is not checked against the cluster. No default (it had one until PIG-113). Helius's docs and their own SDK disagree on the host — this is the SDK's |
| `WEBHOOK_POLL_MS` / `WEBHOOK_BATCH` / `WEBHOOK_LEASE_SECS` / `WEBHOOK_MAX_ATTEMPTS` / `WEBHOOK_GRACE_SECS` / `WEBHOOK_RETAIN_DAYS` | no | `1000` / `50` / `60` / `5` / `120` / `30` | drain pacing. A delivery that fails at its `MAX_ATTEMPTS`th attempt or later is given up on; lowering the cap gives up on nothing by itself. `RETAIN_DAYS` must outlast a dual-run evaluation window — `coverage()` reads those rows |
| `RECONCILE_TIP_INTERVAL_SECS` | no | `30` | ingester only: the tip probe — one `searchAssets` per collection filter, newest-acted-on first. This is the freshness knob; `0` disables it and leaves the hourly sweep as the only correction |
| `RECONCILE_INTERVAL_SECS` | no | `3600` | ingester only: the periodic state sweep (ALG-624), and with it the read of every unburned mint's supply that finds the burns DAS does not flag (PIG-343). A connect lowers it to `RECONNECT_FLOOR` (600 s) for one run rather than bypassing it. `0` disables the sweep **and** the deep pass outright — there is no longer a separate on-`Connected` reconcile for it to leave behind |
| `RECONCILE_DEEP_INTERVAL_SECS` | no | `604800` | ingester only: the weekly deep pass — supply, burned assets, attribute changes |
| `RECONCILE_RPS` | no | `10` | ingester only: RPC ceiling for everything the schedule runs — the probe, the sweep and the deep pass share one limiter, because Helius meters DAS at 10 req/s on the Developer plan and two limiters set to 10 would ask for 20. The live writer is deliberately outside it |
| `RARITY_INTERVAL_SECS` | no | `86400` | ingester only: backstop for the rarity drain (ALG-627). The dirty flag is the real trigger, so this only bounds how long a missed flag can sit; `0` disables the drain |
| `RAFFLES_SWEEP_INTERVAL_SECS` | no | `600` | ingester only, and only where the cluster's `raffles.toml` names a program: the raffles signature sweep (PIG-120), which reads every finalized signature of the program since its checkpoint and holds it against the event log. One `getSignaturesForAddress` when nothing happened and one `getTransaction` per signature when something did, on the `RECONCILE_RPS` budget. A connect lowers it to `RECONNECT_FLOOR` (600 s) for one run. `0` disables it, and with it the only thing that mends what the lanes dropped or misread for the program |

## Clusters (PIG-113)

The indexer used to be mainnet by construction: the Helius hosts were string
literals in `crates/das` and `crates/ingest`, `HELIUS_WEBHOOK_API` defaulted to
the mainnet host, and the stream cursors were named `…:mainnet`. A cluster is
now **config, not code** — nothing in the pipeline branches on it — and one
deployment is one cluster for its whole life: its own Railway environment, its
own Postgres, its own variables. Two exist: `production` indexes mainnet-beta
and `devnet` indexes devnet (PIG-116; see **Environments** under Deployment).

Three rules, each there because of what the alternative does quietly:

- **`SOLANA_CLUSTER` is required** — `devnet` or `mainnet-beta`, spelled
  exactly, and the one variable in `crates/config` with no default. Every other
  knob is merely suboptimal when it falls back; a defaulted cluster is a second
  mainnet indexer writing into the devnet database, healthy by every signal it
  emits. `mainnet` (the Wallet Standard's name for it) is refused like any
  other typo.
- **Endpoints are explicit, never derived.** There is no
  `https://{cluster}.helius-rpc.com` anywhere in the workspace:
  `SOLANA_RPC_URL`, `SOLANA_WS_URL` and `HELIUS_WEBHOOK_API` are each their own
  variable, so a provider swap — or one deployment on a dedicated node — is a
  config change. A missing one is an error in the binary that needs it, naming
  the variable. `SOLANA_WS_URL` is not the RPC URL with the scheme swapped;
  that would be a derived URL. Each is the *bare* endpoint: `HELIUS_API_KEY` is
  appended as `?api-key=` by the client, and a value carrying a query string or
  credentials is rejected, in an error that never repeats it. A redirect is not
  followed either — a `Location` header is an endpoint nobody wrote down, and
  the key would travel with the request — so an endpoint that redirects shows
  up as an HTTP 3xx error to fix in the variable.
- **Agreement is checked, because independent variables can disagree.**

  | check | when | covers | what it catches |
  |---|---|---|---|
  | the hostname names another cluster | parse time, offline | `SOLANA_RPC_URL`, `SOLANA_WS_URL` | `SOLANA_CLUSTER=devnet` with `https://mainnet.helius-rpc.com` — the copy-paste between two environments |
  | `getGenesisHash` is not the cluster's | before the first write | `SOLANA_RPC_URL` | a host with no cluster in its name: a dedicated node, a proxy |

  The second is not paranoia. DAS on the wrong chain does not fail:
  `searchAssets` for a collection it has never heard of is an empty page, and
  the sweep reads an empty page for a `core_collection` as *every stored asset
  left* — the whole population flips to `removed` and the API serves an empty
  collection until a sweep against the right chain brings it back.

  `HELIUS_WEBHOOK_API` gets neither, because its host is not where the cluster
  lives: one management API serves every cluster, and a webhook watches devnet
  only when its `webhookType` is `rawDevnet` rather than `raw`.
  `indexer-admin webhook` derives the type from `SOLANA_CLUSTER`, and a
  registered webhook of the wrong type is a change it rewrites (PIG-139).

What each binary needs:

| binary | `SOLANA_CLUSTER` | `SOLANA_RPC_URL` | `SOLANA_WS_URL` | `HELIUS_WEBHOOK_API` |
|---|---|---|---|---|
| `indexer-api` | required | — | — | — |
| `indexer-ingester` | required | required; genesis-checked at boot | with the `ws` transport | — |
| `indexer-admin` | required | `backfill`, `backfill-activity`; genesis-checked first | — | `webhook` |

And what the cluster changes, which is all of it:

- **The endpoints dialled** — nothing else chooses a host.
- **The webhook type** `indexer-admin webhook` registers: `raw` on
  mainnet-beta, `rawDevnet` on devnet.
- **The cursor keys.** `ingest_state.stream` is `helius-ws:mainnet` /
  `helius-webhook:mainnet` on mainnet-beta — unchanged, because a renamed key
  is a cursor nobody reads — and `…:devnet` on devnet. A cursor is a slot
  number, and slots are only comparable on the chain that produced them
  (devnet ran about 53 million ahead of mainnet on 2026-11-15); checkpoints are
  written with `GREATEST`, so one that ever took the other chain's slot would
  sit above this chain's tip for years.
- **`/health`**, on the api and the ingester: `"cluster":"mainnet-beta"`. On
  the api it is what the deployment was *configured* as — it dials no RPC and
  has nothing to check the claim against. On the ingester a 200 is a verified
  statement: the answer is 503 until the RPC has proved it.
- **The registry `seed` applies** — `config/<cluster>/collections.toml`, with
  its mint lists and the cluster's `raffles.toml` beside it. Each file names
  its cluster and is refused on any other, so mainnet's seventeen thousand
  mints cannot be seeded into the devnet database, which `seed` never deletes
  from. See **One registry per cluster** below.

### How the ingester boots

The webhook receiver comes up first, as it always has — filing a delivery needs
no RPC — but its `/health`, the deploy gate, answers **503 until the cluster is
verified**. Then the ingester asks `SOLANA_RPC_URL` for its genesis hash, and
nothing that writes ownership or activity — the schedule, either consumer —
starts before the answer:

| the endpoint… | the ingester… | a deploy… |
|---|---|---|
| states this cluster's hash | opens the gate (`/health` → 200) and starts ingesting | goes live |
| states another cluster's | exits non-zero, having ingested nothing | fails: `/health` never answered 200, Railway keeps the previous one |
| does not answer | waits, with a capped backoff, for as long as it takes | fails at the 120 s healthcheck, same outcome |

Not answering is never a pass, and never an exit either: Railway's `ON_FAILURE`
gives up after ten restarts, so exiting would turn a Helius incident into an
ingester still down after Helius is back. The gate is what stops waiting from
being a way to go live unverified: a mistyped host or a dead key looks exactly
like an outage from the inside, and neither can replace a working deployment.
A deployment that is *already* live and restarts into an incident is gated by
nothing — the healthcheck only gates deploys — so it waits, receiver up and
filing, and resumes when the endpoint answers.

The cost is one case: **a deploy that coincides with a Helius outage longer
than the healthcheck window fails and has to be redeployed afterwards.** The
gate cannot tell an outage from a misconfiguration, and it sides with the
deployment that is already working.

`/health` is still a liveness check. The gate is a latch — opened once at boot,
never shut again, never re-asked on a probe — the same kind of fact as "it
connected to Postgres and migrated".

SIGTERM ends the wait at once, including while a request to an endpoint that
accepted the connection and then went silent is still open.

`indexer-admin` is a one-shot, so it gives up on an unreachable endpoint as
readily as on a wrong one.

### A devnet configuration

```sh
SOLANA_CLUSTER=devnet
SOLANA_RPC_URL=https://devnet.helius-rpc.com
SOLANA_WS_URL=wss://devnet.helius-rpc.com
HELIUS_WEBHOOK_API=https://api-mainnet.helius-rpc.com  # `indexer-admin webhook` only; one host for every cluster
HELIUS_API_KEY=…                                       # the same key serves both clusters
DATABASE_URL=…                                         # a database of its own, never the mainnet one
```

Locally, against the compose Postgres:

```sh
docker compose exec postgres createdb -U postgres piggygang_indexer_devnet
export DATABASE_URL=postgres://postgres:password@localhost:5433/piggygang_indexer_devnet
export SOLANA_CLUSTER=devnet SOLANA_RPC_URL=https://devnet.helius-rpc.com SOLANA_WS_URL=wss://devnet.helius-rpc.com
cargo run -p indexer-admin -- migrate
cargo run -p indexer-admin -- seed          # config/devnet/collections.toml
PORT=8081 cargo run -p indexer-ingester
```

The first two lines the ingester logs are the ones to look for:

```
cluster: devnet (rpc https://devnet.helius-rpc.com, ws wss://devnet.helius-rpc.com)
cluster verified: the RPC endpoint's genesis hash is devnet's
```

The log names origins only, never a path — a dedicated node's token usually
*is* the path. The devnet registry is four disabled placeholders for now (see
**One registry per cluster**), so the ingester then subscribes to roots and
idles: there is nothing to track until the fixture addresses are filled in
(PIG-139).

### Rolling it out

`SOLANA_CLUSTER` is the first variable a binary cannot boot without, and a
merge never applies `railway.ts`. So the order is the reverse of the usual one
— **apply, then merge**:

1. `railway config plan --environment production`. Expect seven additions and
   nothing else: `SOLANA_CLUSTER` on `api`, `admin` and `ingester`;
   `SOLANA_RPC_URL` on `admin` and `ingester`; `SOLANA_WS_URL` on `ingester`;
   `HELIUS_WEBHOOK_API` on `admin`.
2. `railway config apply --environment production`. Each service redeploys the
   image it is already running, which ignores a name it does not know.
3. Merge. The new image finds its variables on first boot.

Merged first instead, nothing breaks and nothing ships: `api` and `ingester`
fail their healthcheck and Railway keeps the previous deployment, until the
variables exist. Afterwards:

```sh
curl -s https://api.indexer.piggygang.net/health        # "cluster":"mainnet-beta"
curl -s https://ingester.indexer.piggygang.net/health   # likewise
railway logs --service ingester --environment production -d -n 50
# cluster: … / cluster verified: … / resuming helius-webhook:mainnet from <the same cursor>
```

That is the order it actually ran in. #19 and #20 merged before the apply, and
from #19 on every `api` and `ingester` deploy failed its healthcheck
(`SOLANA_CLUSTER is required`) while #17 kept serving, and `admin` came up on
#20 with no cluster at all. The apply on 2026-11-16 shipped them by itself: the
variable change deployed `main`'s newest commit on all three services, so no
manual redeploy was needed, and the ingester resumed `helius-webhook:mainnet`
from the cursor it had stopped at.

### What it does not check

- **The WebSocket endpoint gets the offline check only.** Pubsub does not
  answer `getGenesisHash`, so a `SOLANA_WS_URL` on a host that names no cluster
  is taken at its word. Both Helius hosts name theirs.
- **Nothing ties a database to a cluster.** A devnet-configured
  `indexer-admin backfill` pointed at the mainnet `DATABASE_URL` passes both
  checks — its cluster and its endpoint agree with each other — and then runs a
  devnet backfill over the mainnet registry. On Railway it cannot happen
  (`${{Postgres.DATABASE_URL}}` resolves inside the environment); from a
  workstation holding both sets of credentials it can. A devnet-configured
  `seed` is the same mistake one step earlier, and since PIG-134 it no longer
  refuses: it applies the devnet registry, and the test collections join the
  mainnet one for good, because `seed` never deletes. `indexer-admin` logs
  the cluster and the database target on consecutive lines for exactly that
  reason, and a stamp in the database itself is the real fix — not built here.
- **Which Helius features exist on devnet** is not established by this change;
  PIG-139 runs the backfills there. `getTransactionsForAddress`, which the
  activity backfill depends on, is documented for devnet with **two weeks** of
  history (mainnet's is unlimited), so `backfill-activity` must reach a devnet
  asset within two weeks of its mint or it never sees that event.

### Checked (2026-11-15)

The two genesis hashes were read back from `api.mainnet-beta.solana.com` and
`api.devnet.solana.com`, and the comparison was run for real against both: a
devnet configuration verified against devnet, a mainnet-beta one against
mainnet, and a loopback forwarder — a hostname that names nothing — in front of
devnet under `SOLANA_CLUSTER=mainnet-beta` was refused with both hashes in the
error.

Running it is also what found a leak older than this change. reqwest prints the
request URL in its errors, the URL carries `api-key=`, and callers both logged
those errors and stored them, in `webhook_inbox.last_error` and
`backfill_state.last_error`. The DAS and webhook clients now strip the URL where
the error becomes a string, and a logged endpoint is its origin only — no path,
because a dedicated node's token usually is the path. **Rows and log lines
written before that may still hold the key.** `RUST_LOG=trace` still would:
tungstenite logs the WebSocket upgrade request, query string included.

The first real devnet boot (PIG-116, 2026-11-16) ran the same check against
Helius with a key: the devnet ingester asked `https://devnet.helius-rpc.com`
for its genesis hash and logged `cluster verified: the RPC endpoint's genesis
hash is devnet's` before anything else started. `transactionSubscribe` on devnet
is still unexercised. Devnet runs what production runs, and production retired
the WebSocket lane, so nothing there opens a socket.

## Endpoints

- `GET /health` — liveness (no dependency checks; the Railway deploy gate):
  `{"status":"ok","service":"indexer-api","version":"0.1.0","commit":"<git sha>","cluster":"mainnet-beta"}`
  — `cluster` is the configured `SOLANA_CLUSTER`
- `GET /ready` — readiness: `SELECT 1` with a 2 s bound → `200 {"status":"ready"}`
  or `503 {"status":"unavailable","reason":…}`. Outside `/v1` and outside the API contract.
- `/v1/**` — the whole frozen contract, eleven paths: the browse half
  (ALG-625) and the detail half (ALG-626). Listed under **API contract** below.

## API contract (ALG-620)

`openapi/v1.yaml` is the **frozen** v1 contract — OpenAPI 3.1, hand-written.
ALG-625/626 implement it; the Explorer (ALG-630) generates its typed client from
it and develops against the mock. The schema serves the contract, never the
reverse. `/health` and `/ready` are deliberately outside it.

- `GET /v1/collections` · `GET /v1/collections/{slug}` — the registry plus
  `stats` (supply, holders, burned, indexed, 24h/7d activity, holder cohorts).
- `GET /v1/collections/{slug}/nfts` — the browse grid: `trait[Type]=Value`
  filters, `q`, `sort`, keyset `cursor`.
- `GET /v1/collections/{slug}/facets` — disjunctive trait counts plus `total`,
  the size of the filtered result set.
- `GET /v1/collections/{slug}/holders` · `/activity` — top holders; recent
  events, newest first, each carrying its NFT card.
- `GET /v1/nfts/{id}` · `/activity` · `/owners` — detail, timeline, ownership
  history. `{id}` is the base58 mint or Core asset address; internal ids are
  never exposed.
- `GET /v1/wallets/{address}/nfts` — portfolio grouped by collection. An unknown
  wallet is `200` with an empty portfolio, never `404`.
- `GET /v1/search` — smart search: a pasted mint or wallet resolves to a `route`;
  text and `#N` return hits grouped by collection.

Conventions: JSON fields are **camelCase**, enum *values* are the Postgres CHECK
literals (`token_metadata`, `mint`, `dead`); every property is present, with
explicit `null` rather than omission; keyset cursors are opaque and there is no
`total` on a page (the filtered count is `facets.total`); `priceLamports` is a
decimal **string** and `slot` a number; `X-RateLimit-*` and weak `ETag`s
throughout. Rarity fields exist but are `null` until ALG-627 — freezing them now
means that issue does not have to break a frozen contract.

### Mock server

```sh
docker compose up -d mock                        # Prism on :4010
curl -s localhost:4010/v1/collections | jq
curl -s -H 'Prefer: example=empty' localhost:4010/v1/collections/piggy-sol-gang/nfts
curl -s -H 'Prefer: code=429' localhost:4010/v1/collections
```

Static mode, so responses are the hand-written examples: real slugs, names,
symbols and supplies, but **synthetic** addresses (`SYN…`/`HLD…`/`Sgn…`) — real
on-chain addresses live only in `config/`. The browse example deliberately
includes a burned pig and an unnumbered one so the Explorer can build the greyed
and fallback card states. Named examples (`empty`, `lastPage`, `emptyWallet`,
`byMint`, `byWallet`, `nothing`) and `Prefer: code=<status>` cover the rest.

### One client-side caveat

OpenAPI leaves `deepObject` with array values undefined, and **openapi-fetch's
default query serializer throws** on the `trait` parameter. Supply one:

```ts
createClient<paths>({
  baseUrl: process.env.NEXT_PUBLIC_INDEXER_URL,   // mock: http://localhost:4010
  querySerializer(q) {
    const parts: string[] = [];
    for (const [k, v] of Object.entries(q ?? {})) {
      if (v == null) continue;
      if (k === "trait") {
        for (const [type, values] of Object.entries(v as Record<string, string[]>))
          for (const value of values)
            parts.push(`trait[${encodeURIComponent(type)}]=${encodeURIComponent(value)}`);
      } else if (Array.isArray(v)) {
        for (const item of v) parts.push(`${k}=${encodeURIComponent(String(item))}`);
      } else {
        parts.push(`${k}=${encodeURIComponent(String(v))}`);
      }
    }
    return parts.join("&");
  },
});
```

Prism ignores `trait` entirely, so the mock returns the same page with or
without it — filter *wiring* is only testable against the real API.

## Collections registry (ALG-619)

The registry (`collections`, `collection_mints`, `tokens`) is data, seeded
from the cluster's `config/<cluster>/collections.toml` + `seeds/*.mints.json`
by `indexer-admin seed` — upsert by slug, mint lists insert-only, nothing is
ever deleted, re-running is a no-op. **No on-chain address exists in Rust,
SQL or tests.** Registered on mainnet-beta today (all enabled): Piggy SOL Gang
(10,000 mints), Piggy Girl Gang (5,000), Pig Mud (2,073) — all Metaplex Token
Metadata — Piggy Gang (Metaplex Core, dynamic), and the `$PIGGY` fungible
token (registry only, no balances).

Membership is derived by Postgres from the row (`membership_rule`); backfill,
live pipeline and reconciliation `match` on it, so a new collection is one
TOML entry, `seed`, backfill — zero code:

| Kind | TOML | rule | how members are found |
|---|---|---|---|
| Token Metadata with a certified collection | `standard="token_metadata"`, `address` | `tm_collection` | DAS `searchAssets` by collection |
| Token Metadata without one (the three Piggy TM collections: `collection: null` on chain) | `verified_creator`, `symbol`, `mints = { file, count }` | `tm_allowlist` | the committed mint list (`getAssetBatch`); creator/symbol are validation signals |
| Metaplex Core | `standard="core"`, `address` (CollectionV1), `program` (the Core program, which owns it) | `core_collection` | DAS `searchAssets` by collection; new mints appear automatically |
| Announced / unknown | `enabled = false`, nothing else | NULL | skipped |

Optional per-collection keys: `update_authority`, `image_url`,
`metadata_uri_template` (`{mint}` placeholder — used instead of the on-chain
URI when the original host is dead, as it is for Piggy Girl Gang),
`facet_exclude` (trait types stored but never faceted, e.g. Girl Gang's
per-asset-unique `Name`). The seed refuses to change a collection's
`standard`/`address`/`verified_creator` once it has assets unless
`--allow-identity-change` is given, and refuses a mint already owned by
another collection.

### One registry per cluster (PIG-134)

```
config/
  mainnet-beta/   collections.toml · seeds/*.mints.json · raffles.toml
  devnet/         collections.toml · raffles.toml
  marketplaces.toml
```

`indexer-admin seed` applies `config/<SOLANA_CLUSTER>/collections.toml`. The
directory is the cluster's own name, so there is no default and no fallback
file, and `cargo test` fails if a cluster the binaries accept has no directory.

Picking the file is half of it. **Every registry also names its cluster**
(`cluster = "devnet"`, required), and the loader refuses one that names
another. So an explicit `--config` cannot carry one cluster's registry into
another's database either — which matters, because the seed never deletes:

```
$ SOLANA_CLUSTER=devnet indexer-admin seed --config config/mainnet-beta/collections.toml
Error: config/mainnet-beta/collections.toml is the registry for cluster `mainnet-beta`, and the
cluster in use (SOLANA_CLUSTER) is `devnet` — every cluster has its own under config/<cluster>/, …
```

The file is read before migrations run, so a refusal sends the database
nothing. CI seeds both clusters twice, each into a database of its own, and
asserts the refusal.

`config/marketplaces.toml` stays one file. On a public cluster only the holder
of an address's key can deploy a program there, so a program id names the same
venue wherever it exists and matches nothing where it does not.

**The devnet registry is placeholders today.** It lists the four stand-ins
that the fixtures tool in `piggygang/raffles-program` builds (PIG-115) — Test
SOL Gang, Test Girl Gang, Test Piggy Gang, Test Pig Mud — as disabled rows with
no addresses. Every fixture address derives from the team's devnet fixtures
seed, and that tool's devnet output had not been committed when this was
written (2026-11-15). The localnet output that *is* committed comes from
another seed: its addresses exist on no cluster. To fill it in (PIG-139):

1. In `raffles-program`, `cd scripts/fixtures && cargo run -- --cluster devnet plan`
   — no network, but it needs the seed. It writes `devnet/collections.toml`
   and `devnet/seeds/*.mints.json` in the registry's format.
2. Copy `seeds/` into `config/devnet/` and replace the four placeholder entries
   with the generated ones. The slugs are the same, so a database already
   seeded from the placeholders is updated in place.
3. Keep `cluster = "devnet"`, and give `test-piggy-gang` its `program`
   (`programs.mpl_core` in the tool's `manifest.json`) — the generated file had
   neither on that date. `cargo test` fails on a missing `cluster` and on a
   Core collection without its `program`, which would otherwise record no Core
   transfer, burn or mint.

### The raffles program (`raffles.toml`)

Each cluster directory also holds `raffles.toml`: where the PiggyGang Raffles
program lives on that cluster. The program id is an on-chain address, so it is
written here and not in an env var. A cluster that has the program will read:

```toml
version = 1
cluster = "devnet"
deployed = true
program_id = "…"
deploy_slot = 412345678
```

| key | |
|---|---|
| `cluster` | required; the file is read only for the cluster it names, like the registry |
| `deployed` | required. `false` is how a cluster says it has no program yet — a statement, where a missing file would be a broken image |
| `program_id`, `deploy_slot` | both required when deployed and both forbidden when not: a half-described program is an error, never a quiet "off" |

`deploy_slot` is the slot of the program's **first** deployment — the oldest
transaction in the program address's history — and not the "Last Deployed In
Slot" that `solana program show` prints, which moves with every upgrade. It is
where the signature sweep's first run starts reading
([The raffles signature sweep](#the-raffles-signature-sweep-pig-120)), and the
floor a cold-start replay walks back to (PIG-159).

Both files say `deployed = false` today. Mainnet gets its program id at launch
(PIG-67); devnet's address is already decided, but no account existed there on
2026-11-15. **Two binaries read it**, both at `config/<SOLANA_CLUSTER>/raffles.toml`
relative to their working directory (`/app` in the image), which is why the
file ships in both images: the ingester at boot, which follows the program
where it is deployed ([Live pipeline](#the-raffles-program-followed-live-pig-149)),
and `indexer-admin webhook`, which registers it with Helius beside the tracked
addresses. `data-model::raffles_program` parses and validates it, and
`cargo test` checks that each committed file is read on its own cluster and
refused on every other.

**Turning the program on for a cluster**, in this order:

1. **First, the check #27 left open.** The raffles writer has met an address
   reused within one slot only in histories modelled on the program, never in
   the program's own. So run the pinned program on a local validator through a
   cleanup, a close and a new create at one address in one slot, and through an
   address reused twice in one slot, and replay the resulting log through the
   writer. No file names the program before that has passed.
2. Fill the file in, and in the same commit change the test that says no
   cluster has the program, `the_committed_files_are_valid_and_say_not_deployed`
   in `crates/data-model/src/raffles_program.rs`: this cluster's file now loads
   as `Some`, with a deploy slot above 0. The address stays in `config/`.
3. Merge. The ingester and the admin both watch the file, and each redeploys on
   its own. Wait until the new admin is up and the new ingester is the only one
   running: one that does not follow the program retires its deliveries unread
   ([why, and how to reopen them](#the-raffles-program-followed-live-pig-149)).
4. Register the program with the webhook, after checking that the command names
   it ([Registering it](#registering-it)).
5. Reopen what the older ingester retired unread since the program was deployed:
   a transaction of the program that names a tracked NFT was delivered before
   step 4 too, for the NFT. It is [the statement for a
   rollback](#the-raffles-program-followed-live-pig-149), with the time of the
   deployment.

**Do all of it before the first raffle is created.** The program's other
transactions from before step 4 were never delivered. The signature sweep
(PIG-120) is what brings them in: it starts with the ingester of step 3, its
first run reads from `deploy_slot`, and it takes the program's finalized
history about 250 transactions a run, oldest first. So a raffle created too
early is in the log once the sweep has reached it, minutes later than a lane
would have had it, and until then every later event of it waits for its
create. What the sweep cannot bring is a history the node's
`getSignaturesForAddress` no longer lists: reading the program from an archive
is `backfill-raffles`' job (PIG-159), which is still to come.

## Data model

Forward-only migrations in `crates/data-model/migrations/` (never edit one
after it has been applied anywhere; expand-only across a release because
Railway overlaps old and new replicas and rollback re-deploys an older
binary). Tables:

- `assets` — one row per NFT (`address` = mint or Core asset id, `bigint`
  surrogate key), name → generated `number`, `burned`, `membership_status`,
  observed `owner` + `owner_slot`, `last_activity_*` (trigger-maintained),
  `image_status`. Fetched off-chain JSON lives in `asset_documents`.
- `trait_types` / `trait_values` / `asset_attributes` — per-collection
  dictionary + narrow `(asset, type, value)` rows; `facet_counts` view for the
  unfiltered counts, `indexer_data_model::facets` for the disjunctive
  (marketplace-style) filtered counts.
- `activity` — events keyed `(asset_id, signature, seq)` for at-least-once
  ingest; kinds `mint|transfer|sale|burn|stake|unstake|other` (the API serves
  the first four); shape CHECKs mirror the contract's nullability.
  `asset_signatures` keeps the raw per-asset crawl so ALG-622 can reclassify
  without refetching.
- `ownership_history` — intervals with a GiST `EXCLUDE` (no overlaps ⇒ at
  most one open interval per asset), deferrable; `integrity_*` views are
  what reconciliation (ALG-624) diffs.
- `ingest_state` (slot cursor per live stream, monotonic) and
  `backfill_state` (per-collection job cursors, opaque JSON).
- `collection_stats` view — supply, holders, 24h/7d activity.
- The raffles program (PIG-78, below): `raffle_events`, the append-only event
  log; `raffles`, `entry_positions`, `entry_ranges`, `entry_receipts` and
  `winners`, folded from it; `raffle_config`, `raffle_creators` and
  `raffle_prize_allowlist`, mirrors read from the chain; `raffle_addresses`
  and `raffle_mirror`, what is waiting for a rebuild or a read.

The browse/facet population is "member assets of the collection, burned
included" (the UI greys burned NFTs); only `supply`/`holders` exclude burned.

### Raffles (PIG-78)

`crates/data-model/migrations/20261217001100_raffles.sql` states the writer
contract; `indexer_data_model::raffles` implements it and
`indexer_raffles::projection` feeds it what the decoder (PIG-119) reads. In
short:

- **The log is the truth, the rest is a fold of it.** Every event is stored
  once in `raffle_events`, keyed `(signature, event_index)` — the index counts
  every event of the transaction, so it stays the event's identity when a
  later release decodes more. The table refuses `UPDATE`. A transaction
  delivered again, by either lane, inserts nothing and applies nothing, and a
  reading that *contradicts* the stored one (another event at a stored index)
  writes nothing and is reported, never merged.
- **One Postgres transaction per signature**, locking its raffle addresses
  in address order. An event is applied as it arrives only in order: its
  address is not waiting for a rebuild, the event is no older than the
  newest slot applied there, and its raffle exists. Anything else is stored
  and flags the address; `raffles::rebuild_dirty` deletes the address's rows
  and folds its whole log again. Order inside a slot is unknown, so the fold
  commutes within a slot (counts only grow, the state only moves forward,
  once-only events keep the first), and a slot's events are applied as they
  come in any order.
- **A rebuild folds a flagged address beside its writers** (PIG-149). They
  store their events there and apply none, so the address's rows are the
  rebuild's alone. It reads the log again for what came in meanwhile and goes
  on with that, and only for the last such reading, once one brought few, does
  it lock the address and have them wait. An event that belongs among those
  already folded leaves the address flagged, for the next rebuild. The writers
  of an address that is *not* flagged do apply, so a rebuild of one has them
  wait throughout; the ingester never asks for that.
- **What the finalized chain has of a signature is what stands** (PIG-120;
  `migrations/20261221001200_raffle_sweep.sql` states this part of the
  contract). A delivery is one reading at `confirmed` and may only add to the
  log. `raffles::settle` is the signature sweep's writer, for a reading at
  `finalized`: where it agrees with the log it is written as a delivery's is,
  and where it does not — the signature stored at another slot, another event
  at a stored index, or a stored event at an index the transaction never
  emitted — the signature's events are deleted and the reading's stored in
  their place, in one Postgres transaction under a delivery's locks. None of
  them is applied: every address either reading names is flagged, and the
  rebuild is what takes the deleted events out of the rows (the mirror is
  flagged for a config or registry event). `raffles::remove` does the same
  with nothing in their place, for a signature the finalized chain does not
  have, and only where the log still holds it in the slot its caller saw it
  in. An event stored in a slot the sweep's checkpoint has passed puts its
  signature on the list of what the sweep still has to ask after
  (`raffle_sweep_pending`), in the transaction that stores it: a trigger on
  `raffle_events`, so it holds for every writer, one of a release from before
  the sweep included. The checkpoint's move takes turns with that (advisory
  lock class 120), so the sweep hears of every event written behind it. A reading
  says how many events the program emitted, so an event a
  later release stored, which this one cannot read, is left alone. A rebuild
  that leaves an address clean sets its `applied_slot` to the newest slot left
  in its log, which is an older one after a deletion. The sweep's checkpoint
  and counters are a row of `raffle_job_state`, keyed by program:
  `backfill_state` is keyed by collection.
- **A raffle is the event that created it, not its address**: a closed
  raffle's address can hold a new raffle of the same creator and nonce, and
  one transaction can create several raffles. The closed one keeps its rows.
  A create that would move events already folded (orphans at its address,
  or another raffle's events in its slot) waits for the rebuild, so the
  result never depends on the order of arrival.
- **The config, the creator registry and the prize allowlist are not
  folded** — two changes in one slot do not commute. Their events flag
  `raffle_mirror`, and `raffles::mirror::replace` writes all three from one
  read of the accounts, refusing a read older than the event that flagged
  it. The ingester runs `rebuild_dirty` as events arrive (PIG-149); the read
  itself (account layouts, `getProgramAccounts` with `minContextSlot`) and
  the job that runs it are still to come, and until then `raffle_mirror`
  stays flagged and the three tables stay empty.
- **"Ended" is not stored**: `raffles::phase` derives it from `end_ts` for an
  Active raffle. Nothing here writes `ingest_state`.

`crates/raffles/tests/projection.rs` writes the recorded transactions in the
order they ran, again in both encodings, in other orders followed by a
rebuild, and as the node's finalized answers through `settle`, and requires
the same rows every time; `crates/data-model/tests/raffles.rs` holds the
contract to synthetic events.

### Facet performance (acceptance: < 100 ms)

`cargo run --release -p indexer-admin -- bench` seeds three synthetic
collections (10k PSG-like, 5k PGG-like with a unique-per-asset trait, 10k
Core-like — Piggy-scale, real cardinalities and skew) and times the
disjunctive facet query through the same sqlx path the API will use (the
statement is planned with real parameter values every time —
`persistent(false)` — so no generic-plan surprise). Measured locally on
29 Aug 2026 (PG 17.6 in Docker, M-series laptop): every scenario p50 ≤ 40 ms
(two active types on 10k assets: 39 ms; three types: 33 ms; text search:
5 ms), 5k-asset collection ≤ 22 ms; all three collections are timed. Re-run on real data after the backfill
with `bench --slug piggy-sol-gang` (the scenarios are derived from the
collection's own facet distribution); `--dirty` rewrites 20 % of the rows
first to mimic a live ingester. The query scans the collection's attribute
rows once, so a future 100k-asset external collection would land around
300 ms — the documented escape hatches are an API-side cache for the
unfiltered counts and a materialized `facet_counts`.

## Deployment

Railway, project config in `.railway/railway.ts` (Infrastructure-as-Code).
Flow: push to `main` → GitHub Actions CI → Railway (**Wait for CI** enabled)
builds the Dockerfile → `/health` must return 200 → traffic cutover. Rollback:
`git revert` + push, or dashboard → previous deployment → Redeploy. One that
takes the ingester back to a version that does not follow the raffles program
leaves webhook deliveries to reopen once it is forward again:
[the statement](#the-raffles-program-followed-live-pig-149).

### Environments (PIG-116)

One Railway environment per cluster, in the one `Indexer` project — not a
project per cluster (duplicated setup, no extra isolation), and not one
deployment switched by variables (a mainnet ingester cannot also watch devnet,
and end-to-end tests must never touch the production database):

| environment | cluster | api | ingester | Postgres |
|---|---|---|---|---|
| `production` | `mainnet-beta` | `api.indexer.piggygang.net` | `ingester.indexer.piggygang.net` | its own |
| `devnet` | `devnet` | `api.devnet.indexer.piggygang.net` | `ingester.devnet.indexer.piggygang.net` | its own |

Both run the same four services, the same code and the same transports (the
webhook lane alone, since production retired the WebSocket). `api`, `admin`,
`ingester`, `Postgres` and `postgres-volume` are each one project resource with
an instance per environment, so their IDs are the same in both, while devnet's
volume instance is a disk of its own. Private DNS is per environment:
`postgres.railway.internal` is devnet's own database inside devnet.
`railway.ts` renders each environment from its `ENVIRONMENTS` table (cluster,
endpoints, domains, transports) and throws for an environment the table does
not name, so an unknown one can never be planned with mainnet's values.

**Both environments deploy `main`.** A `devnet` branch was the alternative,
and it loses on every count that matters here:

- Devnet exists for end-to-end tests (PIG-69). Off `main`, they test the code
  production serves, and not a branch that may never merge in that form.
- Migrations are forward-only and **never edited once merged**, because sqlx
  checksums every applied one. A branch that deploys ahead of review would apply
  migrations that can still change, and the first amended one stops devnet's
  `api` from booting.
- CI runs on pushes to `main` and on pull requests only, so a `devnet` branch
  would need a trigger of its own before Wait for CI meant anything there.
- What must not be live on mainnet yet is gated by **config, not by branch**:
  the raffles program is `deployed = false` in
  `config/mainnet-beta/raffles.toml` and `true` in devnet's once it exists.

The price is that devnet never runs code ahead of production, and every merge
builds and deploys twice. It also widens one rule: a variable a binary cannot
boot without is applied **in every environment** before the merge that needs
it.

The drift check is now one plan per environment, and both must exit 0:

```sh
railway config plan --environment production --detailed-exit-code
railway config plan --environment devnet --detailed-exit-code
```

### Services

| Service | Binary | Start | Healthcheck | Why it exists |
|---|---|---|---|---|
| `api` | `indexer-api` (default `BIN`) | image `CMD` | `/health`, 120 s | serves traffic |
| `admin` | `indexer-admin` (`BIN=indexer-admin`) | idles — see below | none | a container to `railway ssh` into and run `migrate` / `seed` against Postgres over the private network |
| `ingester` | `indexer-ingester` (`BIN=indexer-ingester`) | image `CMD` | `/health`, 120 s | the ALG-623 live pipeline **and** the Helius webhook endpoint: one long-lived `transactionSubscribe`, `POST /webhooks/helius`, and the drain that turns both into ownership and activity |

**Deployment contract:** the Dockerfile builds workspace binary
`${BIN}` (default `indexer-api`) and installs it under **its own name** at
`/usr/local/bin/${BIN}`, running as the unprivileged `app` user. The image
records the choice in `APP_BIN` and its `CMD` is
`/bin/sh -c 'exec "$APP_BIN"'`, because an exec-form `CMD` cannot expand a
build arg; `exec` hands PID 1 to the binary. There is deliberately **no
`ENTRYPOINT`** — a Railway start command replaces the ENTRYPOINT, and whether
an image `CMD` is then appended as arguments is undocumented. A service that
serves traffic must listen on `[::]:$PORT`; `RAILWAY_GIT_COMMIT_SHA` is passed
as a build arg and baked into `/health` as `commit`. The `ingester` service
reuses the same Dockerfile with service variable `BIN=indexer-ingester`. It sets
no healthcheck — unset means the deploy goes Active as soon as the container
starts, which is what a service that binds no port needs. The `ingester` no
longer qualifies: it binds `$PORT` for the webhook endpoint and so takes
`/health` and a domain, which means a broken ingester now fails its deploy
instead of going Active regardless. `admin` keeps **no restart
policy**: `restartPolicyType`, `restartPolicyMaxRetries` and `sleepApplication`
are the three fields `config apply` silently drops, so the binary supervises
itself and leans on Railway's default `ON_FAILURE`. (The rest of the `deploy`
block *does* reach the service — `healthcheckPath`, `healthcheckTimeout`,
`multiRegionConfig` and `startCommand` are all live on `api` and `admin`.)

The `admin` container idles on purpose. `indexer-admin` is a CLI with a
*required* subcommand, so the image's default `CMD` would exit 2 immediately and
leave nothing to attach to. Its start command is

```sh
/bin/sh -c "trap 'exit 0' TERM INT; sleep infinity & wait"
```

Railway runs a start command **in exec form** — it replaces the image's
ENTRYPOINT and gets no shell, so `trap`, `&` and `$VAR` only work inside an
explicit `/bin/sh -c` wrapper. The trap matters because a bare `sleep infinity`
becomes PID 1, has no signal handler, and per `pid_namespaces(7)` ignores
SIGTERM, so every redeploy would wait out the grace period and SIGKILL. If the
quoting ever misbehaves, `/bin/sh -c "exec sleep infinity"` is the simpler
fallback (at the cost of that slower shutdown). `admin` has **no healthcheck** and **no
domain**: with `healthcheckPath` unset a deployment goes Active as soon as the
container starts, which is exactly what a service that never binds `$PORT`
needs. It costs roughly $0.15–$0.25/month idle.

`config/` ships in the **admin and ingester images** — the builder stages it
behind a `${BIN}` check and the runtime overlays `/app/dist` onto `/app`, so the
api image stays config-free. The ingester reads `raffles.toml` from it at boot
(PIG-149), and its `watchPatterns` name `config/*/raffles.toml` alone, so a
registry edit redeploys `admin` and not the ingester. It ships whole, both
cluster directories: the same image serves every environment and
`SOLANA_CLUSTER` picks its own. CI asserts both `${BIN}` literals still match
their `Cargo.toml`, because a package rename would otherwise produce a green
build whose `seed` — or whose ingester boot — fails only at run time.

### Infrastructure-as-Code

Railway **deprecated config-as-code**: new services cannot opt into
`railway.json`/`railway.toml`, and existing files stop being read on
**2026-12-01**. Project config therefore lives in `.railway/railway.ts`.

Prerequisites: **Node ≥ 22** (the CLI evaluates the file with
`node --experimental-strip-types`, added in 22.6; Node 26 works too) and the SDK
installed at the repo root — `npm ci`, which installs the locked `railway` —
because the CLI resolves `railway/iac` from `node_modules` rather than injecting
it. `package.json`/`package-lock.json` are committed for that reason; the Rust
workspace has no Node runtime dependency.

```sh
railway config pull --json --environment <env>                # live environment → graph, to compare
railway config plan --environment <env> --detailed-exit-code  # read-only; 0 = no drift, 2 = pending
railway config apply --environment <env> --plan <pinned> --yes
```

**Nothing applies this file but you, and one environment at a time.**
`plan`/`apply` read `.railway/railway.ts` from the working tree and reconcile
one environment of the *linked* project: the one `--environment` names, or the
linked one without it. CLI 5.45.10 had no such flag; 5.74.0 has it on `plan`,
`apply` and `pull`. **Always pass it**: the file renders a different
environment for each value, and throws for one its table does not name. No CI
job runs the CLI, and Railway's GitHub integration deploys images: it never
reads `.railway/`, which is also dockerignored and in no service's watch
patterns. So merging to `main` changes project config not at all — it only
redeploys existing services whose watch patterns match. Treat both plans exiting
0 as the standing drift check; if one does not, the committed file and that
environment have diverged.

One consequence worth stating on its own: **a variable a binary cannot boot
without has to be applied before the merge that needs it**, not after.
`SOLANA_CLUSTER` is the first such variable — see *Rolling it out* under
**Clusters**.

**Always author `railway.ts` from `railway config pull`, never by hand and
never from `railway config migrate`.** IaC treats omission as deletion, so a
file that does not mention the Postgres service invites the reconciler to delete
Postgres *and its volume*; `pull` imports the whole project, secrets included as
`preserve()`. With two environments `pull` is a comparison, no longer an
author: it writes one environment, flat, and `--force` would replace the
`ENVIRONMENTS` table with it. Read `railway config pull --json --environment
<env>` against what the file renders instead. Anything live in an environment
and missing from its render is a deletion waiting for the next apply. Before any
`apply`, read the plan and abort on any
`delete`/`replace`/`recreate`, on any change under `Postgres`, or on any removal
of `HELIUS_API_KEY`. **Never pass `--confirm-destructive`** — needing it is the
abort signal, and usually means a service name's casing is wrong
(`Postgres`, not `postgres`).

Secrets stay in Railway: render them as `preserve()`, never as literals in
`railway.ts`. `.railway/` and `node_modules/` are dockerignored so the IaC
toolchain never enters the build context (both `COPY . .` stages would
otherwise bust the cargo-chef layer on every edit).

### The IaC option surface

`docs.railway.com/infrastructure-as-code/reference` documents only a subset —
it omits `build.builder`, `build.dockerfilePath`, `build.watchPatterns`, the
whole `deploy` block (restart policy, cron, `sleepApplication`, limit
overrides), `networking`, and `github(..., { checkSuites })`. **The
authoritative surface is the bundled type declarations in the `railway` npm
package** (`IntentServiceConfig` in `node_modules/railway/dist/`). Read those,
not the website, before concluding something must be set by hand.

Three places the docs mislead:

- **Custom domains cannot be registered from IaC** — one of the two genuinely
  out-of-band steps in this project (the other is creating an environment).
  `domains: ["…"]` is *descriptive*: it names a domain Railway already has, and
  `config plan` refuses outright to create one (*"Custom-domain registration is
  not supported by Railway configuration"*). `api`'s line worked only because
  that domain predates the IaC file. Create the domain first, then list it in
  `ENVIRONMENTS`:

  ```sh
  railway domain ingester.indexer.piggygang.net --port 8080 --service ingester --environment production
  ```

  **`--port 8080` is not optional.** The bare-string form compiles to
  `{ port: 8080 }` in the SDK, so a domain created against another target port
  leaves `plan` with a change it can never converge on; use the
  `{ domain, port }` object form if you ever need a different one. Note this
  restriction appears in neither the SDK types nor its README — both claim
  domains are describable — so the CLI's error string is the only place it is
  stated.

- **Regions.** The IaC reference's example key is `europe-west4`, which is not a
  valid region id. `railway config pull` round-trips the short code — this
  project uses `ams`. The SDK does not validate region strings (`BucketRegion`
  is the only region union), so a wrong one type-checks and fails at apply.
- **Wait for CI** is `source: github(repo, { checkSuites: true })`.

And one SDK bug worth knowing before you reach for the escape hatch:
`normalizeNetworking` writes `customDomains`/`tcpProxies` *after* spreading
`networking`, so with the `domains`/`tcp` shorthand absent both keys become
`undefined` and are pruned. A hand-authored
`networking: { customDomains: { "x": null } }` is therefore **silently dropped**
in `railway@3.11.0` — which also makes the CLI's own advice for removing a TCP
proxy unexecutable. Deleting a domain means the dashboard or `railway domain`.
Only `serviceDomains` and `privateNetworkEndpoint` survive that spread, which is
why `api`'s `privateNetworkEndpoint` works.

Watch patterns matter more than they look: without them **every push rebuilds
every service**, including README-only commits, and an `admin` rebuild tears
down an SSH session mid-command. Railway's build cache is per service, so
`admin`'s first build recompiles the whole dependency graph.

### Standing up an environment

How `devnet` was made (2026-11-16), and so how the next one would be:

1. **An entry in `ENVIRONMENTS` first** — cluster, endpoints, domains,
   transports. The file throws for an environment it does not name.
2. **An empty environment**: `railway environment new devnet`. Never
   `--duplicate production`: a duplicate copies production's variables, mainnet
   endpoints and webhook secret included, and deploys them.
3. **Plan and apply without the domains.** `plan` refuses a domain Railway does
   not have yet, and IaC cannot create one. Plan from a copy of the file with
   the new entry's two domain lines removed, kept in `.railway/` so `railway/iac`
   still resolves (`--file .railway/bootstrap.ts --environment devnet`). Expect
   five creations and nothing else: services `api`, `admin`, `ingester`,
   database `Postgres`, volume `postgres-volume`. The apply binds them by name
   to the project's existing services, so the IDs are production's. Postgres
   gets credentials of its own, and the volume a new, empty disk.
4. **The secrets, the moment `apply` returns.** The cold build is the window,
   and the ingester does not boot without them:

   ```sh
   # KEY: production's, read with `railway variable list --service admin --environment production --json`
   printf '%s' "$KEY" | railway variable set HELIUS_API_KEY --stdin --service admin --environment devnet
   printf '%s' "$KEY" | railway variable set HELIUS_API_KEY --stdin --service ingester --environment devnet --skip-deploys
   openssl rand -hex 32 | tr -d '\n' | railway variable set HELIUS_WEBHOOK_SECRET --stdin --service ingester --environment devnet
   ```

   One Helius key serves both clusters. The webhook secret is the environment's
   own and never production's: each environment registers its own webhook, and
   the secret is that webhook's whole authenticity check. The last `set`
   deploys, so the ingester's first deployment has both.
5. **The domains**, out of band:
   `railway domain <host> --port 8080 --service <api|ingester> --environment devnet`.
   Each prints a CNAME to an `*.up.railway.app` target and a
   `_railway-verify.<host>` TXT record. `piggygang.net` is on Vercel DNS (team
   PiggyGang), next to production's pairs. The certificate followed about two
   minutes after the records.
6. **Plan the committed file, and apply once more.** The services an apply
   *creates* come up **without Wait for CI**: `source.checkSuites` is dropped on
   create. So the first plan of the real file reads
   `~ Update <svc> source.checkSuites (null → true)` for each service. Until that
   is applied, a push deploys there without waiting for CI. After it, the plan
   must exit 0.
7. **Check from outside**: `/health` on both hosts reports the cluster, `/ready`
   is 200, and a `POST /webhooks/helius` with a wrong `Authorization` is a 401.
   The ingester's log says `cluster verified: …` before anything else starts.

Registering the environment's Helius webhook is a separate step, and costs
credits: see **Registering it** under Webhooks. Devnet's is PIG-139's.

### Operating the admin service

```sh
railway ssh keys add --key ~/.ssh/id_ed25519.pub --name "laptop"   # once per account
railway ssh --service admin --environment production -- indexer-admin migrate
railway ssh --service admin --environment production -- indexer-admin seed --config /app/config/mainnet-beta/collections.toml --dry-run
railway ssh --service admin --environment production -- indexer-admin seed --config /app/config/mainnet-beta/collections.toml
railway ssh --service admin --environment production -- indexer-admin seed --config /app/config/mainnet-beta/collections.toml --expect-unchanged
railway ssh --service admin --environment devnet -- indexer-admin seed --config /app/config/devnet/collections.toml
```

Pass `--environment` every time. Without it the session lands in the linked
environment, and each environment's `admin` holds that environment's database.
The bare `indexer-admin seed` picks the same file from `SOLANA_CLUSTER`, but by
a path relative to `/app`. Either way the wrong environment's line fails
instead of seeding: a registry names its cluster and is refused on any other.

Pass `--config` as an **absolute path** so nothing depends on where the SSH
session lands, and prefer this non-interactive form: `railway ssh --session`
auto-installs tmux, which will not work here (the container runs as uid 10001
and apt lists are removed), and without tmux a dropped connection SIGHUPs the
command. That is safe — `seed` is a single transaction and idempotent, so an
interrupted run rolls back cleanly — but you would have to re-run it blind.

**Never run bare `indexer-admin bench` against production:** with no `--slug`
it seeds three synthetic `bench-*` collections into the live database, and
unlike `seed` it is not one transaction. Use
`indexer-admin bench --slug piggy-sol-gang`, and `indexer-admin bench --clean`
to remove bench data. Never `--dirty` on production.

Railway gotchas (verified 2026-08-30):

- The healthcheck **gates deploys only** — it is not uptime monitoring. Add an
  external pinger for real alerting (ALG-628).
- **Wait for CI waits on ALL GitHub check suites** — a stray failing
  third-party check silently blocks deploys.
- **Config-as-code is deprecated.** New services cannot use it; existing
  `railway.json`/`railway.toml` stop being read on **2026-12-01**. Use
  `.railway/railway.ts`, and see the IaC warnings above before any `apply`.
- **IaC omission means deletion** — a resource missing from `railway.ts` is a
  deletion candidate, Postgres and its volume included.
- **A config file's settings are never written back to the dashboard** — "the
  settings in the dashboard will not be updated with the settings defined in
  code". So a service migrating off `railway.json` must have those settings
  authored in `railway.ts` (or entered by hand) *before* the file is dropped.
- **The IaC docs are an incomplete subset** of the SDK's real option surface,
  and their region example is wrong. Trust the bundled `.d.ts`, not the website.
- **Node ≥ 22 is required** to evaluate `railway.ts`; on Node 20 the CLI fails
  with `node: bad option: --experimental-strip-types`.
- **Run `railway config` as `railway` itself**, not through a wrapper such as
  `timeout`. The SDK checks the CLI's version by running `$_ --version`, and
  `$_` is then the wrapper, so a new enough CLI fails with *requires Railway CLI
  5.42.1 or newer*.
- Service variables reach the Docker build **only when the Dockerfile declares
  a matching `ARG`**.

### Deploy troubleshooting

The API boots by validating `DATABASE_URL`, logging the sanitized target
(`database target: <host>:<port>/<db> as <user>`), retrying connectivity for
up to 60 s and then running migrations; a failing migration is fatal on
purpose. Reading the log:

- Exits immediately with *unresolved Railway reference* or *points at
  localhost inside a Railway container* → the service variable is wrong. It
  must be exactly `${{Postgres.DATABASE_URL}}` — not the `.env.example` value
  with the reference appended, which is what produced
  `postgres://…@localhost:5433/piggygang_indexer${{…}}` on the first deploy.
- `database not reachable (Connection refused …)` against
  `postgres.railway.internal` → Postgres is down, or in another environment
  than the `api` service.
- `failed to lookup address` → private networking / DNS not ready; the retry
  covers Railway's start-up delay.
- Keep `RUST_LOG=info` in production: `debug` logs every SQL statement,
  including the full migration bodies.

### One-time bootstrap

1. Install the Railway GitHub App on the `piggygang` org (access to
   `piggygang/indexer`).
2. `railway login` → `railway init` (project `piggygang-indexer`).
3. In the dashboard set the region to **EU West Metal (Amsterdam)** *before*
   provisioning Postgres — volumes are region-pinned.
4. `railway add --database postgres` (confirm it landed in Amsterdam).
5. `railway add --repo piggygang/indexer`; in the dashboard: rename the
   service `api`, branch `main`, enable **Wait for CI**, set Watch Paths,
   confirm region.
6. Variables on `api`: `SOLANA_CLUSTER` (required — the api does not boot
   without it), `HELIUS_API_KEY`, `DATABASE_URL=${{Postgres.DATABASE_URL}}`,
   `RUST_LOG=info`.
7. Push → CI green → build → healthcheck → ACTIVE. `railway domain --service
   api`, then `curl https://<domain>/health`.
8. `railway link` in the repo dir (enables `railway logs` / `railway ssh`).

### Adding the `admin` service

Done once, on top of the bootstrap above. Snapshot first — `railway variables
--service api` and `--service Postgres` to a directory **outside the repo**, and
confirm a recent Postgres backup exists.

1. `nvm use 24` (or newer) and `npm install railway`, then `railway config pull`
   to baseline the live project as code.
2. Add the `admin` service to `.railway/railway.ts` and author the settings the
   old `railway.api.json` supplied onto `api` — `build.builder`/`dockerfilePath`/
   `watchPatterns`, `healthcheck`, `healthcheckTimeout`, `deploy.restartPolicyType`
   and `restartPolicyMaxRetries`. Leave the Postgres and volume blocks
   byte-identical to what `pull` produced.
3. `railway config plan --out <file>`, read every line against the abort list in
   **Infrastructure-as-Code** above, then
   `railway config apply --plan <file> --yes`. Apply **before** touching the
   config-file setting: until this runs, the api's builder, watch patterns,
   healthcheck and restart policy are `null` in its stored settings.
4. Dashboard → `api` → Settings → **clear the Config file path**, then delete
   `railway.api.json` and push. A service managed by `railway.json` cannot also
   be managed by `railway.ts`.
5. Verify: `railway ssh --service admin -- indexer-admin --version`,
   `-- ls /app/config/mainnet-beta/seeds`, and that `DATABASE_URL` resolves to
   `postgres.railway.internal` (not `proxy.rlwy.net`, not a literal `${{…}}`).
   Then run `migrate` and `seed` per **Operating the admin service**.

#### Retiring `railway.api.json`

The repo no longer carries a config-as-code file; `.railway/railway.ts` is the
single source of truth. Railway **never writes config-file values back into the
dashboard**, so everything that file supplied had to be re-authored — in
`railway.ts`, since the SDK can express all of it — before the file was deleted.
Order, per service:

1. Author the settings in `railway.ts` and `railway config apply` them. Do this
   first: `railway config plan` against this project showed every one of those
   api settings as `null`, i.e. they lived only in the file and never reached
   the service's stored settings.
2. Clear the service's **Config file path** in the dashboard. A service managed
   by `railway.json` cannot also be managed by `railway.ts`, and what Railway
   does with a path pointing at a *missing* file is undocumented — so the path
   is cleared before the file is deleted, never after.
3. Delete the file and push.

## CI runners (PIG-456)

CI is one workflow, `.github/workflows/ci.yml` (`CI`). Its three jobs,
`check`, `openapi` and `authority-check`, run on GitHub's `ubuntu-latest`, and
PIG-458 is to move them to [RunsOn](https://runs-on.com) runners in
piggygang's own AWS account, in eu-central-1. The rules for the whole org are
in the private `.github-private` repository, under `runners/`:

- `ISOLATION.md` says which repositories may use the runners and how a fork's
  code is kept off them.
- `CAPACITY.md` sets the runner size, the timeouts and the concurrency.

Two things about this repository decide what a move may change:

- **Railway's Wait for CI waits on every GitHub Actions check suite of a
  `main` commit** (Railway gotchas, above), and each workflow run is one suite.
  When any run fails, Railway skips the commit's deploy at once: failed
  Dependabot runs did that to `4aba09d` and `b7ac990` in December 2026, though
  CI passed on both. A job waiting for a runner holds the deploy back, and
  after two hours Railway skips it. That is why the pilot's legs below never
  run on a commit that `main` has, and why the rollback is a single pull
  request.
- **The only check branch protection requires is `CodeRabbit`**, which an app
  reports, not a job (read on 2026-12-21, and no ruleset applies). Renaming a
  job could not block a merge. A move keeps every name anyway, the workflow's
  included: `check`, `openapi` and `authority-check` in `CI`. The inventory
  (`runners/INVENTORY.md`) and this README name them, and a second workflow
  would be a second suite for Railway to wait on.

### The runner pilot

`.github/workflows/runner-pilot.yml` tries a RunsOn runner before any job moves
to one. Its `fmt` job runs `check`'s steps up to its fmt step on one commit, in
two legs:

- `fmt (baseline)` runs on `ubuntu-latest`.
- `fmt (pilot)` runs on `runs-on=${{ github.run_id }}/runner=2cpu-linux-x64`,
  a RunsOn runner with 2 vCPUs on x64. RunsOn starts it on Spot where EC2 has
  capacity.

The inventory named `openapi` as the candidate. The pilot uses `check`'s fmt
step instead: `check` has the cache that a move has to show working, and
`openapi` has none.

Only a maintainer's dispatch runs the pilot, never a pull request, so no fork's
code reaches the RunsOn runner. A copy of the repository skips the whole run,
because it has no RunsOn runner to give it.

**The legs run only on a commit that `main` doesn't have**, so no leg fails or
waits for a runner on a commit that Railway is waiting to deploy. The ref alone
doesn't tell: a branch just cut from `main`, or a tag, can be on `main`'s
commit. So a first job on GitHub's runner, `gate`, asks GitHub to compare the
commit with `main`. The legs run when it is `ahead` or has `diverged`, and are
skipped on `main`'s commit, where a warning on the run says so. They are
skipped as well when the gate itself fails, and the run still passes
(`continue-on-error`), because Railway reads the run's result and not a job's.
A dispatch on `main` itself skips `gate` too. Even so, don't dispatch on a
commit that is waiting to deploy: the deploy would wait for the gate, which
takes seconds, or as long as GitHub needs to find it a runner.

A merged branch leaves its pilot runs behind. `main`'s history has to be
linear, so a merge is a squash or a rebase, and GitHub makes new commits for
both. Only a commit pushed straight to `main`, which branch protection leaves
to an admin, would bring its pilot runs along, so don't push one that has any.

Two inputs make a run's first attempt go wrong, so that a re-run has something
to put right:

```bash
B=<a branch with a commit of its own, if only an empty one>
gh workflow run runner-pilot.yml --ref "$B"               # both legs
gh workflow run runner-pilot.yml --ref "$B" -f fail=true  # the check fails on the first attempt
gh workflow run runner-pilot.yml --ref "$B" -f hold=5     # the first attempt waits 5 minutes before the check
gh run cancel <run>                                       # during the hold, or before a runner comes
gh run rerun <run> --failed                               # the legs that failed or were cancelled, once more
```

A second run on the same branch cancels one still in progress: the workflow's
concurrency group is `runner-pilot-<ref>` (`CAPACITY.md`, rule 3). Dispatch one
run at a time.

Each leg keeps a report for each attempt, as the artifact
`runner-pilot-<leg>-attempt-<n>`, whether the check passed or failed. It
records:

- the runner, its image and system, and its CPUs, memory and disk
- rustup, rustc, cargo, rustfmt and git
- Docker, psql and Python, which the rest of CI takes from the image
- whether the cache hit
- what the check found, and how long it took

On the RunsOn runner, the report adds the EC2 instance as its metadata service
describes it: id, type, architecture, image, zone and lifecycle. It also gives
the account, cut to its last four digits because the log is public. A
cancelled attempt keeps no report, but its lines are in its log, as far as it
got.

Each leg has a cache entry of its own, keyed by its name, so that one leg's
entry is never the other's hit. `check` saves to the cache on `main` only. The
pilot never runs on `main`, so it saves on its branch.

### Moving a job to RunsOn, and back

A job moves by its `runs-on` alone. Its id, name, steps and workflow stay the
same, so nothing that refers to it changes, and `CI` stays one suite. A job
that runs on `pull_request` first checks where the pull request comes from, as
`ISOLATION.md` requires. A pull request from a fork keeps GitHub's image:

```yaml
runs-on: ${{ github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name != github.repository && 'ubuntu-latest' || format('runs-on={0}/runner=2cpu-linux-x64', github.run_id) }}
```

A matrix leg moves the way the pilot's does: it gets a `runner` beside its
`os`, read as `matrix.runner || matrix.os` behind the same condition.

**That check is not what keeps a fork off the runners.** A fork's pull request
runs the workflow as the fork has it, so a fork can rewrite the check. What
stops it is GitHub's approval: the repository and the org are both set to
`all_external_contributors` (read on 2026-12-21), so no job of an outside
contributor's pull request starts until a maintainer approves the run. Members
of the org and collaborators here need no approval. Before approving a run,
read what the pull request changes under `.github/`. The setting reads back
with:

```bash
gh api repos/piggygang/indexer/actions/permissions/fork-pr-contributor-approval
```

**The rollback puts the same lines back, in one pull request.** A job's
`runs-on` returns to `ubuntu-latest`, or a leg loses its `runner` line. No
name changes, so branch protection needs nothing. The pull request's own
checks run the workflow from its merge commit, on GitHub's runners, so they
pass even while RunsOn is down. Once it merges, `main`'s CI runs on GitHub's
runners too.

**That brings CI back, but it deploys nothing.** No service watches
`.github/`, so Railway makes no deployment for a commit that changes only the
workflow: `0030d68` passed CI on 2026-12-20 and got none. An earlier commit
whose CI waits for a RunsOn runner goes on waiting, and two hours after its
push Railway skips its deploy. To ship it, deploy the rollback's commit, which
contains its code too, once nothing older can still go out:

1. From the rollback's merge until the last step, merge nothing else.
2. Wait until CI has passed on the rollback's commit:

   ```bash
   C=<the rollback's commit on main, the full SHA>
   gh run list --workflow ci.yml --commit "$C"
   ```

3. Wait until no earlier deploy is still waiting, on any service, in either
   environment. The dashboard then lists it as skipped (**Show Skipped**), or as
   deployed, if RunsOn came back and its CI passed.
4. Deploy the rollback's commit on each service that missed a deploy, and check
   in the dashboard that it is the active deployment:

   ```bash
   railway redeploy --service <service> --environment <production|devnet> --commit "$C"   # CLI 5.71.0
   ```

If the code can't wait for step 3, do step 4 first, and once more after step 3
wherever an earlier commit went out over it.

The rollback doesn't reach two kinds of run:

- **The earlier commit's CI** keeps asking for a RunsOn runner until GitHub
  cancels it after 24 hours. Don't cancel it yourself while its deploy still
  waits. Railway ignores a cancelled run when another one on the commit passed,
  as CodeQL's does on every `main` commit, so it would deploy a commit whose CI
  never finished.
- **Other open pull requests** keep the workflow their first run used, and a
  re-run uses it again. Each needs a new push, or an update from `main`.

## DAS backfill (ALG-621)

`indexer-admin backfill` fills `assets`, `asset_attributes` and
`asset_documents` from Helius DAS plus each collection's off-chain metadata.
It is the first thing that puts real chain state in the database, and
everything after it (ALG-622/623/624) builds on that baseline.

```sh
cargo run -p indexer-admin -- backfill --slug piggy-sol-gang --limit 25   # smoke run
cargo run -p indexer-admin -- backfill                                    # every enabled collection
cargo run -p indexer-admin -- backfill --check-images                     # opt-in reachability pass
cargo run -p indexer-admin -- backfill --expect-unchanged                 # proves a re-run changes nothing
```

**Membership comes from the registry, not from code.** The pass `match`es on
`collections.membership_rule`: `tm_allowlist` enumerates the committed mint
list and asks DAS `getAssetBatch` (1 000 ids per call, so the three Piggy
Token Metadata collections are ~18 calls); `core_collection` and
`tm_collection` page `searchAssets` by collection address. Adding a collection
stays one TOML entry plus `seed`.

**Idempotency is structural, not a convention.** Every upsert carries a
`WHERE … IS DISTINCT FROM …` guard, so an unchanged row produces no tuple and
never fires the `updated_at` trigger; `--expect-unchanged` exits non-zero if
anything moved, and `SELECT count(*) FROM assets WHERE updated_at > $t` is the
independent check. A second pass over an unchanged collection also issues zero
HTTP requests: a document is re-fetched only when it is missing, or when the
URI we would fetch today differs from the one recorded in
`metadata_source_uri`.

That last clause is what makes a dead metadata host recoverable with no code
change. Pig Mud's on-chain URIs point at the defunct shdw-drive host, so its
assets, names and owners come from DAS while its attributes stay empty and the
run reports the gap. Adding a `metadata_uri_template` to its entry in
`config/mainnet-beta/collections.toml` once the files are re-hosted changes the
computed URI, and the next run
re-fetches and fills in. An asset whose document could not be read is
deliberately left out of the attribute delete scope, so a failed fetch never
wipes good data.

**What it does not write.** No `ownership_history`: DAS reports the current
owner but not the slot at which that ownership began, and stamping the
snapshot slot would make `/nfts/{id}/owners` claim a pig held since 2021 was
acquired today. The contract already promises `heldSince: null` until the
activity backfill (ALG-622) runs, and leaving the table empty keeps ALG-624's
"empty means healthy" integrity view meaningful. `image_status` is likewise
untouched unless `--check-images` is passed — the contract defines `unknown`
as "not checked, load optimistically".

`owner_slot` is stamped from a `getSlot` taken **before** each DAS call, a
conservative lower bound on the observation, and the writer only advances
ownership under `EXCLUDED.owner_slot > assets.owner_slot`. The slot alone is
never a reason to write, or every pass would rewrite every row.

Progress and results are durable in `backfill_state` (`kind = 'das_assets'`),
so a run's outcome is readable after the fact without scrollback:

```sh
psql "$DATABASE_URL" -c "SELECT c.slug, s.status, s.progress \
  FROM backfill_state s JOIN collections c ON c.id = s.collection_id \
 WHERE s.kind = 'das_assets';"
```

Ids DAS does not know are counted and sampled into `progress.missing`, never
invented as rows to make a supply count reconcile.

### First full run (2026-09-02, mainnet)

| collection | rule | members | burned | supply | holders | attrs | documents | elapsed |
|---|---|---|---|---|---|---|---|---|
| piggy-sol-gang | tm_allowlist | 10 000 | 1 847 | 8 153 | 2 817 | 89 775 | 9 975 | 247 s |
| piggy-girl-gang | tm_allowlist | 5 000 | 0 | 5 000 | 1 883 | 45 000 | 5 000 | 68 s |
| pig-mud | tm_allowlist | 2 073 | 0 | 2 073 | 915 | 2 068 | 0 | 32 s |
| piggy-gang | core_collection | 747 | 2 | 745 | 103 | 4 965 | 747 | 21 s |

`members` equals the registry mint count for all three allowlist collections, 0
ids were unknown to DAS, and `integrity_allowlist_violation`,
`integrity_symbol_mismatch` and `integrity_owner_mismatch` are all empty. The
immediate re-run reported every asset `unchanged`, `--expect-unchanged` exited
0, and `count(*) WHERE updated_at > $t0` was 0 on `assets` and 0 on
`asset_documents` — the three independent forms of the no-op proof. PSG, PGG
and the Core collection issued **zero** HTTP document requests on that second
pass.

Two things the run taught us that the config had wrong:

- **Pig Mud is not trait-less.** DAS still serves metadata it cached before the
  collection's host died, and it carries exactly one trait — a per-asset-unique
  `Name` ("Pig Mud #348"). The backfill's facet-cardinality warning caught it on
  a five-asset smoke run, and the fix was one `facet_exclude` line. Its documents
  remain unfetchable: the on-chain URIs point at `storageapi.fleek.co`, which
  answers **HTTP 530**, not 404 — so unlike a truly absent host each asset costs
  the full retry budget, which is the whole 30 s of a pig-mud no-op run. That
  disappears when the files are re-hosted.
- **Burns do not track the Core swap.** 1 847 SOL Gang pigs are burned but only
  747 Core assets exist, so roughly 1 100 were burned without a corresponding
  Core mint. Worth knowing before anyone reads `supply` as "10 000 minus swaps".

### Running it on Railway

Both halves are in place. `HELIUS_API_KEY` is set on the `admin` service —
`preserve()` does not copy a value between services, so it had to be set there
directly — and the `admin` env block in `.railway/railway.ts` now declares
`HELIUS_API_KEY: preserve()` to match.

The second half was originally skipped, and the gap is the cautionary tale: IaC
treats omission as deletion, so from the moment the key was set until the moment
it was declared, every `railway config plan` carried a destructive
`- Delete variable admin.HELIUS_API_KEY`. Nothing applied it — merging never
applies IaC — but it made `plan` unusable as a drift check and it would have
taken the key with it on the next apply. **Set the variable and declare it in
the same change.**

Also note `DATABASE_MAX_CONNECTIONS = "2"` on `admin`: enough for the backfill,
which uses one pooled connection at a time, but leaves no headroom if a second
one-off run overlaps.

```sh
railway ssh --service admin --environment production -- indexer-admin backfill --slug piggy-sol-gang
```

## Historical activity backfill (ALG-622)

`indexer-admin backfill-activity` builds the full timeline per NFT from
archival RPC — mint, transfers, priced sales, burns — and the
`ownership_history` intervals derived from them. Until it runs,
`/nfts/{id}/activity` is empty, `heldSince` and `MintInfo` are null, and
`ActivitySummary` cannot be served at all; the frozen contract promises all
four.

```sh
cargo run -p indexer-admin -- backfill-activity --slug piggy-sol-gang --limit 40
cargo run -p indexer-admin -- backfill-activity --address <mint>   # one asset
cargo run -p indexer-admin -- backfill-activity --reprice-only     # no network
```

### One call per asset, expanding only when it has to

The transport is Helius's `getTransactionsForAddress`: it returns full
transactions in the same `jsonParsed` shape the WebSocket delivers, so the
crawl feeds the *same* decoder as the live path, and each row carries
`blockTime`, so it never calls `getBlockTime`. One paged call replaces
`getSignaturesForAddress` plus a `getTransaction` per signature, at ~10 credits
per 100 transactions. Page until `data` is empty, **never** until the
`paginationToken` is null — the endpoint returns one on the last non-empty page
too.

Querying the mint address is not enough, and this is measured rather than
assumed. A plain `spl-token` `transfer` names neither the mint nor the wallets,
so an escrow-era marketplace move is invisible there. On one 2021 pig the mint
address returned 40 transactions and its token accounts revealed **3 more that
moved the token** — the Magic Eden and Solanart escrow moves, which are exactly
the sales worth pricing.

So the crawl is adaptive. It derives the ownership chain from what the asset's
own address returned and stops if the chain is contiguous *and* ends on the
owner DAS reports — the issue's own acceptance criterion, used as the stop
condition. Otherwise it expands to the token accounts named in the
transactions it already has and goes round again. The fixpoint closes in two
rounds; measured over 40 SOL Gang pigs, 16 needed the expansion and 24 did not.

### Pre-2022 transactions carry no owner

Solana only added `owner` to transaction token balances in late 2021. Across
2021-era pig transactions the field is present on **0 of 65** token balances
and on **94 of 94** from 2022 on. The live decoder reads it and requires a
receiver, so without help every 2021 transfer decodes to nothing — precisely
the assets this issue exists for.

The crawl therefore harvests a token-account → wallet map from the same
transactions (the ATA program's `create` names the wallet; `initializeAccount`
names the owner; a `setAuthority` names the owner before and after it) and
hands it to the decoder as `DecodeContext::token_account_owners`. On the pig
above that resolved 11 of 11 token accounts and produced a contiguous chain
ending on the DAS owner.

**The map moves on with the transactions** (PIG-187). A token account can be
given to another wallet, which is how the marketplaces of 2021 took a listing
([below](#escrow-custody-is-recorded-honestly)). The map used to hold one owner
per account for all time, so a row stored for 2021 can name a wallet that got
the account later: on 2026-12-21, 3 900 rows from before November 2021 named the
Piggy staking vault, which is first seen taking a pig on 2021-11-21. Now every
account starts with the first owner any transaction names and changes hands as
the crawl reads on. Only `--reclassify` corrects the rows already stored, because
the new reading contradicts them.

**So the order they are read in matters**, and the archive only says which slot
each is in. Read the wrong way round, a pig listed and bought in one slot is sold
by the seller and listed after that, and no sorting of the finished events makes
the marketplace the one who sold it. The token accounts tell, with or without an
owner: every transaction shows which of them it finds the pig in and which it
leaves it in. So a slot's transactions are read in the order in which each finds
things the way the one before left them (`crates/activity/src/order.rs`), and by
signature where they do not say. This is rare: among the 2 430 mainnet
transactions PIG-187 was checked against, no two that succeeded share a pig and a
slot.

### Pricing a sale

`price_lamports` is **what the buyer's wallet actually paid**: their lamport
outflow, less their transaction fee, less the rent they funded into token
accounts. Rent is the whole difficulty — a sale moves price, fee and account
rent through the same balances. Whose rent it is comes from the instructions that
paid it, and is whoever paid the most into the account, because it need not be
the wallet that pays the fee (PIG-187): a sponsor can sign and leave the buyer to
open their own account, and a bid's escrow can open the bidder's. The rent in an
account that is closed goes to whoever
`closeAccount` names, and makes the NFT no cheaper for them. Checked against
Helius's own parser on 25 sales it can price, 19 match to the lamport. The six that differ are Magic Eden
charging a taker fee or royalty *on top* of the list price (+0.3% to +7.5%), so
our number is the larger, and one Solanart sale differs by a single lamport of
rent rounding. We also price 20 sales Helius's parser cannot attribute at all.

An accepted bid is paid out of an escrow, and the buyer's wallet does not move.
The price is then **what that escrow gave** (PIG-187): the largest amount any
one account gave, and never more than all of them gave less what came back to
the buyer, since an escrow can hold more than the bid. Of 22 accepted bids whose
price Magic Eden's own log states, 20 match to the lamport and two are 0.25%
under, where the bidder got a rebate. `price_candidate.source` says which side a
price was read from: `buyer`, `escrow` (`credited` in rows from before), or
`seller` as a last resort, which is a lower bound.

**Money in a transaction is not yet a price** (PIG-187):

- Whoever gives an NFT away is not the one who pays for it, and whoever gets it
  is not the one who is paid. Without that rule 451 DigitalEyes listings of 2021
  were served as sales at 0.0116 SOL, which is what it cost to list.
- A pig whose token account is signed over is paid for by whoever gets the
  account, or by nobody. Of the 757 this was checked against five were sales, and
  each buyer paid out of their own wallet. Four others were let out of staking,
  and the wallet that signed for it kept the rent of the stake's record, up to
  0.037 SOL. Read as an accepted bid, that was a price.
- An NFT that is paid for with another NFT has no price. The money beside it is
  the marketplace's fee. The other one can come out of an escrow, which nothing
  ties to the buyer, so a present to the seller in the same transaction hides the
  price as well. One that is only burned or minted beside the sale paid for
  nothing.
- Below 0.006 SOL it is taken for account rent. All 9 sales stored below that
  had rent in their price, and the cheapest one that had not cost 0.00615 SOL.

A marketplace move we cannot price stays an honest `transfer`:
`activity_sale_has_price` forbids a priceless sale, and inventing one would be
worse. The derived amount goes into `details.price_candidate` either way —
which is what makes `--reprice-only` a **database-only** pass. Adding a venue
to `config/marketplaces.toml` and re-running it turned 30 transfers into priced
sales in 0.1 s against a deliberately unroutable RPC endpoint.

Only rows this backfill wrote carry a candidate; the live pipeline records the
program ids but no amount, so repricing a transfer the *ingester* stored means
re-crawling that asset (`--address <mint> --reclassify`) rather than
`--reprice-only`. And that pass takes the candidate as it finds it: one from
before PIG-187 was read by the rules of its day, and only `--reclassify` reads it
again.

### Venues live in config, never in Rust

Marketplace program ids are on-chain addresses, so they live in
`config/marketplaces.toml` like every other address. That is the whole reason
the decoder captures invoked program ids as *data*. `label` is served verbatim
as `ActivityEvent.marketplace`, which the contract types as free text so venues
can be learned without a contract change.

Two entries were confirmed against this collection's own history (Helius parses
their transactions as `NFT_SALE/MAGIC_EDEN` and `NFT_SALE/SOLANART`); the rest
come from public program-address mappings. One of them was **left out** at
first. The program `HZaWnda…` was certainly a marketplace — pigs list into a
constant escrow wallet and its sales pay the collection's royalty — but nothing
found by then said whose, and a guessed brand would be served to API clients as
fact. PIG-187 found it: it is **Alpha Art**, and the evidence is beside its
entry. Its sales had been stored as honest transfers with the price already
derived, so naming it takes that entry plus `--reprice-only`. The same issue
added Magic Eden's third program, which fills its collection offers.

### Escrow custody is recorded honestly

A listing hands the pig to the marketplace, so the chain shows the escrow as
owner for the listing period. That is what the chain says, and it is what keeps
the derived history consistent with `assets.owner` — DAS reports the escrow as
owner too — so `integrity_owner_mismatch` stays empty.

There are two ways to hand it over. The token moves into an account of the
marketplace's, or the seller signs their whole token account over to it and the
token stays where it is. Magic Eden's first two programs, DigitalEyes, Solanart
and the Piggy staking program do the second, and Alpha Art did both; a delisting
or an unstaking signs the account back, and with Magic Eden's first program so
does the sale, to the buyer. Only the first way was read until PIG-187
([how it is now](#live-pipeline-alg-623)), so what was stored before lacks those
events ([how much that was](#coverage-pig-187)).

### Metaplex Core is classified from its own instructions

The RPC does not parse Core's Borsh instructions, but the decoder reads the
three that move ownership (see [Live pipeline](#live-pipeline-alg-623)), and the
crawl uses the same decoder — so a Core asset's history comes out as mint,
transfers and burn like any other, checked against DAS by the same chain verdict.
Core marketplace sales are priced from the same lamport deltas; a venue missing
from `config/marketplaces.toml` leaves an honest transfer with its
`price_candidate`, for `--reprice-only` later. Anything the decoder does not
classify is stored raw and, if nothing else was, reported as `unverifiable`.

Core history recorded before this existed is empty, not wrong:
`seed` (which fills `collections.program`, added empty by its migration), then
`backfill-activity --slug piggy-gang` fills it in, and writes are signature-keyed,
so events the live pipeline has meanwhile stored are redeliveries.

### Verifying a run

```sh
SELECT count(*) FROM integrity_owner_mismatch;   -- must be 0
```

That is the acceptance criterion, and the backfill asks the same view per asset
after writing, so its `still disagree with DAS` count and this query cannot
drift apart. Over 40 SOL Gang pigs: 1 055 signatures, 295 events, 45 sales,
**0 mismatches**, and a second run with `--expect-unchanged` writes nothing.

It says where a timeline *ends*, though, and nothing about what is missing on
the way: `indexer-admin coverage` counts both ([Coverage](#coverage-pig-187)).

An out-of-order event — one older than what the live pipeline already recorded
— is stored but not applied, exactly as the writer contract says; the crawl
then runs `rebuild_ownership` for that asset itself, so a backfill over a
running system converges instead of leaving `ownership_dirty` set.

A re-crawl is also a re-decoding, and after a decoder change not the same one.
Where a transaction's stored rows are not contained in the fresh reading of it,
the crawl writes none of that reading and counts the events as `contradicted`
(the cross-check line prints the total, the log names each asset and signature).
`--address <mint> --reclassify` is the remedy; see
[Live pipeline](#live-pipeline-alg-623) for why half of it is worse than none.

**`--reclassify` replaces what the crawl has read, and nothing else** (PIG-187).
It used to delete all of an asset's events and write the crawl's, so a transfer
the live pipeline recorded while the crawl waited for the archive was gone. Now
it looks for every transaction that is stored, also when the timeline is complete
without it, and replaces the events of those it finds. The others keep theirs,
counted as `kept` (the cross-check line prints the total, the log names the
signatures), and the rebuild puts them in their place among the new ones. All of
an asset is written in one transaction, so the API never serves a half of it.

### Coverage (PIG-187)

How much of each asset's history is recorded, and what the rest lacks:

```sh
cargo run -p indexer-admin -- coverage                        # one row per collection
cargo run -p indexer-admin -- coverage --slug pig-mud --list  # and each incomplete asset, with why
```

It reads the database and nothing else, and prints a Markdown table. The
baseline, production on 2026-12-21:

| collection      | assets | burned | no mint | never crawled | unverifiable | owner mismatch | with a gap |  gaps | complete |
| --------------- | -----: | -----: | ------: | ------------: | -----------: | -------------: | ---------: | ----: | -------: |
| piggy-sol-gang  |  10000 |   2160 |       0 |             0 |            0 |           1041 |       3407 |  5577 |     5689 |
| piggy-girl-gang |   5000 |    584 |       0 |             0 |            0 |            192 |       1371 |  2267 |     3499 |
| pig-mud         |   2073 |     82 |       0 |             0 |            0 |             14 |          1 |     1 |     2058 |
| piggy-gang      |    747 |      2 |       0 |             0 |            0 |              0 |          0 |     0 |      747 |

(Counted from the public API, before the command was deployed. The command has
one more column, `to rebuild`: assets with stored events that are not applied
yet.)

An asset is **complete** when its timeline has the mint, has no gap, and ends on
the owner the asset has, or with the burn of a burned one.

- **No mint**: the timeline does not start at the beginning.
- **Never crawled**: neither an event nor a signature is stored.
  **Unverifiable**: signatures are, and none of them became an event.
- **Owner mismatch**: `integrity_owner_mismatch`, the timeline ends on somebody
  else.
- **With a gap**: a move is missing on the way, so the next event is sent by
  somebody who, as far as the timeline knows, did not have the NFT. No integrity
  view sees that, because the event after a lost one puts the owner right again.

So every asset had been crawled, and what was missing had one cause: an NFT that
changes hands together with its token account
([Live pipeline](#live-pipeline-alg-623)). Stored timelines do not mend
themselves when the decoder learns to read that, so each collection takes one
more crawl.

**Pig Mud lacked 15 events, one for each of its 15 incomplete assets**: 14 Magic
Eden listings, and a pig that left Alpha Art's escrow in a version-1
transaction. The hourly sweep adds the 14 that show as a mismatch. The crawl adds
all of them, and turns 43 stored transfers into the Alpha Art sales they were,
where the collection had one sale before:

```sh
indexer-admin backfill-activity --slug pig-mud --reclassify --marketplaces /app/config/marketplaces.toml
```

**SOL Gang and Girl Gang need `--reclassify` too, and never a plain crawl.**
Their rows of 2021 can name wallets that got the token account later
([above](#pre-2022-transactions-carry-no-owner)). The new reading contradicts
those, so a plain crawl leaves them and adds only what is missing around them.
Rehearsed on 37 pigs of the two collections, with their recorded mainnet
transactions: 10 were complete to begin with, 6 after a plain crawl, and all 37
after `--reclassify`. A run after that changed nothing. By the number of calls
those pigs took, the whole of both is about 2 M Helius credits and 6 hours at the
default 10 requests a second; Pig Mud is about 0.15 M and 25 minutes.

**A repair rewrites history that has been served.** The contract calls the
activity and owners feeds append-only. This is the exception: the rows of every
asset it goes over are deleted and written again, under new ids. Whoever keeps
pages of those feeds has to fetch them again after the run; the only sign of it is
a changed `ETag` when they ask for a page once more. And a client that is paging
at that moment can miss events of the slot its cursor is in.

## Live pipeline (ALG-623)

`indexer-ingester` keeps the database current from Helius Enhanced WebSockets:
ownership changes, Core mints, metadata refreshes and the `activity` timeline.
It is the first writer of `activity` and `ownership_history` in this repo.

```sh
cargo run -p indexer-ingester                       # needs HELIUS_API_KEY, SOLANA_RPC_URL, SOLANA_WS_URL
cargo run -p indexer-admin -- rebuild-ownership     # repair flagged assets
```

**One subscription, one connection.** `transactionSubscribe` with
`accountInclude` = all 17 073 tracked mints plus the Core collection address —
`accountInclude` accepts up to 50 000, so it fits, and server-side filtering
means only our own transactions are delivered (~100 credits/day against 10M).
One filter rather than one per collection because a swap burns a SOL Gang pig
and mints a Core asset **in the same signature**: per-collection filters would
deliver and bill for that transaction twice. Commitment is `confirmed`;
`processed` can be rolled back and there is no un-write path for an activity
row. The Core arm is why the address list is stable — Core passes the
collection account on every member instruction, so one address catches
transfers *and mints of assets that do not exist yet*, and individual Core
asset addresses never enter the filter.

**Classification comes from balances, not instruction shapes.** The decoder
reads `meta.preTokenBalances`/`postTokenBalances`, so it is correct for
`transfer` (which carries no mint), `transferChecked`, a CPI transfer inside a
marketplace instruction, and token-2022 alike. It gates on
`decimals == 0 && amount == "1"` so a SOL or `$PIGGY` leg in the same
transaction is never read as an NFT move. No on-chain address appears in Rust:
`jsonParsed` labels SPL instructions by name, and Metaplex Core is recognised
structurally against the collection address the registry supplies.

**Between the two balances, the instructions are followed.** A balance is the
state before the transaction and the state after it. That describes a token
which moves once, and says nothing about an account the token only passed
through. On 2026-09-12 a wallet took pigs out of an old marketplace escrow and
burned them, each in one transaction: open a token account, have the escrow
program transfer the pig into it, `burn`, `closeAccount`. That account exists at
neither end, so it has no balance on either side — the transfer had no receiver,
the burn had no token, and a transaction that destroyed an NFT decoded to
nothing (PIG-343). The decoder now keeps a ledger: it starts from the
pre-balances, each `transfer` moves the token to its destination whatever the
balances say about that account, and a later `transfer` or `burn` finds it
there. An account opened inside the transaction is named by the instruction
that opened it (`initializeAccount*`, or the ATA program's `create`). So that
transaction reads as a transfer from the escrow to the wallet and a burn by the
wallet, `seq` 0 and 1 — and so does a move-and-burn through an account that was
there all along, empty, and a second hop in one transaction, neither of which
was read before. A token enters the ledger only from a pre-balance of exactly
one token with no decimals, so an instruction is never believed on its own.

**An NFT also changes hands without moving** (PIG-187). `setAuthority` with
`accountOwner` gives a whole token account to another wallet, with the token
still in it. That is how a pig is listed on Magic Eden and staked with the Piggy
program ([above](#escrow-custody-is-recorded-honestly)). No `transfer` runs, so
the decoder read nothing, and the timeline went on naming the seller. It is now
a `transfer` from the wallet that signed the account over to the one that has
it, with `setAuthority` in `details.instruction`. Only what the transaction
leaves behind is reported, as the asset's last event of it: where a marketplace
takes a listing and fills it in one transaction, the account is signed over and
the token then leaves it, and that is the one move from the seller to the buyer
it has always been read as. An empty account handed over is no event, but a token
that arrives in it later in the transaction goes to its new owner.

**And the amount is read.** The token program accepts a `transfer` or a `burn`
of zero. An account holding an NFT, named by one, used to decode as a real
transfer — or as a burn, which is the one thing recorded here that nothing ever
takes back. `amount` (or `tokenAmount.amount`) has to be `1`.

**A transaction stored under one reading is never half-rewritten under
another.** `seq` is an ordinal — the n-th event the decoder read for that asset
in that transaction — so it names an event only while the decoder reads the
same events. One that learns to read an *earlier* instruction renumbers
everything after it: a token that leaves an account, comes back and is burned
used to read as `[burn]` and now reads as `[transfer, transfer, burn]`. Replayed
over the stored row through `ON CONFLICT DO NOTHING`, the first transfer is
dropped as a "redelivery" of the burn and a second burn is inserted beside it.
So before a signature's events are written for an asset they are held against
what is stored for it (`activity::contradicts`): the new reading may only *add*
to the old one — every stored row the same event, same kind and receiver, at the
same `seq`. Otherwise nothing of it is written, the asset and signature are
logged, and the count is `contradicted`. That is a reclassification, and it has
one owner: `backfill-activity --address <mint> --reclassify`, which replaces an
asset's rows as a set and prices what it re-inserts. The live path, every
recovery walk and the crawl itself all go through the same rule.

The comparison and all the events are one Postgres transaction under the asset's
lock (PIG-187). Two writers running *different* decoders that reach the same
transaction at the same moment — the overlap of a rolling deploy, a rollback, a
crawl beside the live pipeline — therefore take turns, and the second is held
against what the first has stored. And a process that ends between two events of
an asset leaves neither. The pipeline used to commit each on its own, and unless
the transport delivered the transaction again, the second was lost: a recovery
walk does not read one again that something of is on record.

**Metaplex Core has no token balances, so its moves are read from the
instruction.** A Core asset instruction opens with `(asset, collection)`, and the
first data byte is Core's discriminator — a protocol constant, not an address.
Three shapes are classified, each checked against a Piggy Gang mainnet transaction
and Core's own `Instruction: …` log line: `TransferV1` (`[14, 0]`, new owner at
account 4), `BurnV1` (`[12, 0]`) and `CreateV2` (`20`, owner at account 4). A
2-byte instruction cannot be an Anchor marketplace's, whose discriminator alone is
8. None of it is read unless `programId` is the collection's `program` in the
registry: the layout proves nothing about who issued it — any program can be
invoked with our collection at account 1 and `[14, 0]` as its data — and a
lookalike, like every Core instruction while `program` is unset, stays a touch
for DAS to answer. The sender is left `NULL`: Core keeps the owner in the asset account, which a
transaction does not carry. Everything else — `UpdateV2`, the plugin family, a
compressed asset's transfer, `CreateV1`, which no Piggy Gang mint uses — stays a
bare touch, and the pipeline still refreshes it from DAS.

This replaced asking DAS who owned the asset *now* and diffing that against the
database, which recorded **no** Core transfer from 2026-09-03 to 2026-10-27 while
the owners stayed right. DAS trails the chain, so the live path read the seller
and saw no change; the tip probe then patched the owner with `apply_state`
*before* replaying the signature, so the replay saw none either. Eight marketplace
moves went unrecorded — five sales and three listings returned from escrow.
`live_pipeline.rs` pins both halves with DAS unroutable, and both tests fail
against the old decoder.

**Sales are not classified here.** A marketplace-mediated change is recorded
honestly as a `transfer`, with the invoked program ids in `activity.details` so
ALG-622 can reclassify it into a priced `sale` without re-fetching. Inventing a
price to satisfy `activity_sale_has_price` would be worse than an honest
transfer.

**Gap recovery, because the transport has none.** There is no `fromSlot` on
WebSockets, so `ResumeFrom::Slot` is honoured as a *floor* and the consumer
reconciles `(cursor, tip]` on **every** `Connected` — cold start, crash restart
and mid-run reconnect are one code path. Tier 1 sweeps every tracked asset
through `getAssetBatch` (~18 calls, ~200 credits) into the backfill's own
`upsert_batch`, whose `owner_slot` guard means a sweep can never clobber a
newer live observation. Tier 2 takes the assets that disagree and walks
`getSignaturesForAddress` back to the cursor, replaying each transaction
through the *same* decoder and writer tagged `source = 'reconcile'`.

What it cannot recover, stated rather than papered over: an ownership
round-trip inside one gap (a state diff sees no change), and a transaction that
never names the asset — a legacy `spl_token::transfer` between two existing
ATAs carries no mint, and neither does a bare `setAuthority`, so neither the
filter nor `getSignaturesForAddress(mint)` sees it. In both cases the *state* is
still corrected and no activity row is
invented. Measure the second one before relying on the timeline being complete;
if coverage is short, ALG-624's periodic sweep is load-bearing rather than
optional.

**A fresh slot is not a missing slot.** The WebSocket notification carries no
`blockTime` and `activity.block_time` is `NOT NULL`, so the live path resolves
it with `getBlockTime` — and the stream delivers at `confirmed`, where a slot
that new routinely answers *"Block not available for slot N"* simply because
the block has not landed on the node that answered. Production lost a real
transfer to exactly that on 2026-09-07: the event decoded, the block time did
not resolve, the signature was parked and never written. A failure is now
retried on a short backoff (400/900/2000 ms) before it is believed. Both halves
are pinned by tests — one where the block lands on the third attempt and must
be believed, one where it never lands and must still park rather than hang.
Recovery is unaffected: `getSignaturesForAddress` carries `blockTime`, so that
path seeds the cache and never calls `getBlockTime` at all.

**A new Core mint's attributes arrive late, in their own task.** DAS indexes a
mint's metadata a beat after the mint is visible on chain, so the first read
routinely has no attributes and the only remedy is to wait. Waiting used to
happen inline — up to 26 s inside `handle`, during which the consumer read
nothing from a socket that drops what it cannot deliver, *and* 26 s before the
mint appeared in the API at all. The row and its activity are now written from
the first read and a spawned task fills the attributes in, stamped with the
mint's slot so `upsert_batch`'s `owner_slot` guard lets a transfer that lands
meanwhile win. Late metadata can never resurrect a stale owner.

**Out-of-order events are flagged, not applied.** An event predating the
asset's open interval — or one whose `from_owner` disagrees with it, which
means an intermediate event was missed, or a mint that finds one at all — is
stored and sets `assets.ownership_dirty`. `indexer-admin rebuild-ownership`
re-derives that asset's intervals from stored activity and clears the flag.

**Inside one slot, the token says what came first** (PIG-187). Nothing stored
orders two transactions of one slot, and a bot does buy a pig on one marketplace
and sell it on another inside one. Only the holder can send it, so a slot's
transactions go in the order with the fewest gaps, a gap being a sender who did
not have the pig: where they can all follow on from one another they do, and
where a move is missing that is the only gap. The mint is first and a burn last,
and what this leaves open stays in the order it was stored in
(`activity::in_timeline_order`, used by the rebuild and by the crawl). In a
timeline without its mint nobody knows who had the pig to begin with, so the
first to send it is no gap, which is how the crawl and `coverage` count too. The
order used to be `(slot, seq)` and then whichever row came first, and of the
three assets with such a slot two were stored as sold before they were bought.

**The owner column moves inside a slot too, but never back** (PIG-187).
`owner_slot` says when the owner was last seen, and an event replaces an owner
seen in an earlier slot. In the event's own slot it replaces only the wallet it
took the asset from, so an asset listed and bought in one slot ends with the
buyer. Any other owner of that slot is an answer of DAS that already includes the
event, and a listing that arrives late does not put the escrow in the buyer's
place. An answer that names that very wallet is taken for one from before the
event. The pig could also have gone back to it inside the slot, but not one of
the 120 488 events on record on 2026-12-21 is such a return, and that event, or
the next look at DAS, would put the wallet in place again. The rebuild keeps to
the same rule. It used to write the end of the timeline into the column whatever
DAS had said since, so an asset whose last move is not on record got its previous
owner back and, until the next sweep, looked complete.

**Operational notes.** The binary supervises itself (Railway's default
`ON_FAILURE` gives up after ten retries, and `deploy.restartPolicyType` is
silently dropped by `config apply`), installs a real SIGTERM handler because
the Dockerfile execs it as PID 1, and exits if the checkpoint stops advancing
so the restart policy brings it back into a reconciling start. Progress is
durable in `ingest_state`, whose `updated_at` moves on every checkpoint even
when the slot does not — so `now() - updated_at > 2 min` is an external
"wedged" predicate for ALG-628.

### The raffles program, followed live (PIG-149)

Where a cluster's `raffles.toml` names the program, the ingester follows it
too: every event `indexer-raffles` decodes goes to the raffles projection
([Raffles](#raffles-pig-78)) as its transaction arrives, on either lane. Where
the file says `deployed = false` — mainnet-beta, until PIG-67 — none of it
runs: no filter, no decoder, no task, and the spec is the one it was.

- **The program is a filter of its own.** The WebSocket spec gains `raffles`,
  `accountInclude = [program id]`, beside the tracked filter. The tracked list
  changes whenever the registry does and is re-subscribed then; the program's
  filter never changes, so registry churn never touches it. The price is that
  a transaction matching both — a create that escrows a tracked NFT, or any
  other that names a tracked mint — arrives twice, and the writer makes the
  second a no-op. The webhook has one list, so the program id joins it
  (`indexer-admin webhook`, [Registering it](#registering-it)), and the inbox
  drain re-fetches the program's transactions with `getTransaction` like every
  other. Both come from `registry::watched`, and a test holds the spec to the
  webhook's list.
- **Routing is by content.** Every transaction goes through the ownership path
  and then the raffles path, whichever lane or filter delivered it — a webhook
  delivery names no filter. Each finds nothing in what is not its own, and a
  transaction with none of the program's events costs nothing more: no block
  time is asked for.
- **A block time is never invented.** `raffle_events.block_time` is `NOT NULL`.
  The webhook lane's `getTransaction` answer carries one; the WebSocket's
  notification does not, so the cache and `getBlockTime`, with the retries
  above, date it. A transaction that still has none is logged and counted
  `untimed`, nothing of it is written, and it is handed back like a write that
  failed.
- **Neither half of a transaction takes the other down.** The raffles path runs
  even when the ownership path failed, which still ends the lane's run as it
  always has. A raffles write that fails never does: it is tried three times
  within a second and a half, and then the consumer hands the transaction back
  to its transport (`IngestSource::redeliver`) and goes on to the next. The
  inbox keeps the row, with the reason in `last_error`, delivers it again when
  its lease runs out, and gives up on it at the attempt cap like on any other:
  after four minutes of failures, at the defaults. The WebSocket has no copy to
  deliver again, says so in the log, and leaves what only it delivered to the
  signature sweep (PIG-120).
- **What arrives out of order is folded again, off the consumer's path.** An
  event the writer cannot apply as it arrives is stored and flags its address,
  and `raffles::rebuild_dirty` refolds the address in a task of its own, woken
  by the write that flagged it and on a 10 s tick besides (which also picks up
  what a stopped process left). A rebuild refolds the address's whole log,
  seconds for a raffle of a thousand claims, and **a live write does not wait
  for that**: it stores its event and goes on, or twenty late claims in a row
  would hold up everything behind them for twenty rebuilds. It waits only if it
  comes during the rebuild's last reading of the log: the longest wait measured
  was 14 ms beside a raffle of 1,000 claims, and 161 ms beside one of 20,000,
  more than there are NFTs to claim with (release build). A look goes on until
  no flagged address it has not tried is left: one that fails stays flagged for
  the next look and holds up none behind it, and one flagged again while it was
  rebuilt takes another turn.
- **An ingester that does not follow the program retires its deliveries
  unread.** It finds nothing in them, as in any transaction that is not its own,
  and a retired row is not read again. So register the program only once the
  ingester that follows it is the only one running. After a rollback past that
  version, wait until that is so again, and then reopen what was retired since
  the rollback was started: the older one drains as soon as it boots.

  ```sql
  UPDATE webhook_inbox
     SET id = DEFAULT, processed_at = NULL, claimed_at = NULL, attempts = 0
   WHERE processed_at >= '<when the rollback was started>' AND NOT failed
     AND body::text LIKE '%<program id>%';
  ```

  `body` is what Helius sent, every account the transaction names included, so
  this picks every delivery of the program's retired since then, the ones given
  up on among them, and one whose last attempt may still be under way. It does
  not ask the log which of them were read: an older decoder stores the events it
  knows and leaves out the rest, so a transaction with one event there may still
  be missing another. For the same reason it is the statement to run, from the
  time the program was upgraded, once an ingester whose pin has caught up with it
  is the only one running. Each delivery costs one `getTransaction`, and both
  paths make a no-op of what is recorded already. The inbox keeps retired rows
  for `WEBHOOK_RETAIN_DAYS` (30); past that it is the signature sweep's.

  Reopening adds the events the log lacks and replaces none. If an earlier
  reading missed an event with others after it, the log has the next one at its
  index. The full reading contradicts that, so the writer refuses all of it and
  logs a warning, and the event stays missing however recent the row is.
  Replacing a signature's events is the signature sweep's (PIG-120), which
  does it as its checkpoint passes the transaction's slot. For a transaction
  behind the checkpoint, [move the checkpoint
  back](#the-raffles-signature-sweep-pig-120).
- **What it does not do.** The reconcile's pipelines do not follow the program:
  an NFT's recovery walk passes only the raffles transactions that touched
  that NFT. Closing the program's own gaps is the signature sweep's job
  ([below](#the-raffles-signature-sweep-pig-120)). The chain read that fills
  the config and the two registries is still to come: they are only flagged
  (`raffle_mirror`). The counters
  are in the lane's stop line (`raffle_events`, `raffle_redelivered`,
  `raffle_deferred`, `raffle_unfinished`) and kept out of the NFT drift metric.

`services/ingester/tests/raffles.rs` drives a create, a claim and a draw
through each lane's payload shape against Postgres, with the program's bytes
written from the pinned IDL under synthetic keys, and a redelivery from the
other lane, an out-of-order pair, an event that comes in late while its address
is rebuilt and the rebuild task's wake-up besides. Its failures are injected in
Postgres: a raffles write that mends between two tries and one that never does,
an NFT write failing beside a raffle's, the webhook lane whole (inbox and
consumer) delivering one again while the transfer behind it goes through, the
same lane writing a raffle behind a transfer that never does, and more stuck
addresses than one listing holds.

### The raffles signature sweep (PIG-120)

A lane reads a transaction once, at `confirmed`, and neither lane delivers
every one: the WebSocket has no replay, a webhook delivery runs out of
attempts, and a raffles write that failed every try is handed back to a
transport that may keep no copy. What a lane did deliver may not be what
stands, either. A transaction on a fork that was dropped can run again in
another slot, or never, and a reading that missed an event leaves the later
ones at indexes a delivery, which may only add to the log, can never move. So
where the cluster has the program, the schedule runs a sweep of the program's
signatures every `RAFFLES_SWEEP_INTERVAL_SECS` (600):

- **It reads every signature the finalized chain lists for the program since
  its checkpoint, the ones the log already has included.** One
  `getSignaturesForAddress(program id)` at `finalized`, paged until a page is
  empty, and one `getTransaction` at `finalized` per signature. Ten minutes in
  which nothing happened cost the one listing call. A failed transaction is
  fetched only where the log holds something of its signature.
- **Each reading is held against the log** (`raffles::settle`,
  [Raffles](#raffles-pig-78)). The log has all of it: nothing changes. The log
  lacks it, or an event of it: the events are added and the transaction is
  counted `recovered`, whether or not a lane delivered it, since the log is all
  the sweep asks. The log contradicts it: the signature's events are deleted
  and the finalized ones stored in their place, every address either reading
  names is flagged and refolded by the rebuild task, and the transaction is
  counted `replaced`, apart from the recovered ones.
- **A signature the log holds and the finalized chain does not is removed.**
  Once the listing is settled, the run asks by name after every signature on
  the list of what is still to be asked after (`raffle_sweep_pending`, next
  point), and after every one the log holds in the slots above the checkpoint
  that it has the whole listing of: `getSignatureStatuses` with the history
  searched, then `getTransaction` at `finalized`. A transaction that is served
  is settled like a listed one. One that a node which has seen the run's
  finalized slot, and the slot the log holds the signature in, does not know
  and does not serve is held against the finalized blocks, and where they show
  that slot without it, it emitted nothing: its events are deleted, its
  addresses flagged, and it is counted `removed`. (The second slot is the
  higher one when a run's finalized slot came from a node that was behind: a
  signature on the list is behind the checkpoint, which an earlier run's node
  took further.)
  **The node's "I do not know it" removes nothing by itself.** A node says
  that of a transaction that was dropped with its fork, and in the same words
  of every transaction in a part of the chain's history it does not keep:
  everything before some slot, or a stretch in the middle, with older and
  newer transactions known all the same. What a removal rests on is a
  finalized block, which is a statement about its own slot whatever else the
  node keeps (`getBlocksWithLimit` from the slot the log holds the signature
  in, then `getBlock` of the slot that names, the signatures alone). Either it
  is that slot's block, and does not list the signature. Or that slot has no
  block and the first finalized block after it was built on one from before
  it (`parentSlot`): the chain skipped the slot, which is what a dropped fork
  leaves, and one block says so on its own. A node that does not have the
  slot's block answers with a later one, built on that slot or on one after
  it, and that shows nothing; neither does a refusal, or a block that lists a
  signature the node says it does not know. Then nothing is removed, the run
  says why in a `warn`, and the signature goes to the back of the list. Each
  signature is held against its own slot, so one the node cannot decide holds
  back no other, and a slot's blocks are read once a run however many
  signatures the log holds in it.
  Only the execution the node was asked about
  goes: if another writer has stored the signature in another slot meanwhile,
  that is the execution it got once its fork was dropped, and it stays. If a
  removed transaction runs later after all, that execution is listed and read
  like any other. Anything short of all of it — the node knows the signature
  and has not finalized it, the node is behind, its answers disagree, its
  blocks do not show the slot — changes nothing, and the next run asks again.
- **The checkpoint passes nothing unasked.** No run reads a slot behind the
  checkpoint again, so a signature goes on the list of what is still to be
  asked after (`raffle_sweep_pending`, a row each) in the transaction that
  would otherwise strand it. The checkpoint's move past a slot puts it there,
  for every signature the log holds in that slot that the run did not just
  verify against the chain — and for one it did verify that the log holds
  another number of events of by then, a delivery having added one in
  between. And the log itself does, by a trigger, for an event stored in a
  slot the checkpoint has already passed: a lane minutes late, or a delivery
  reopened by hand. So a run that fails or is stopped past a slot loses
  nothing, and what a late lane writes of a dropped fork is removed by the
  next run, and again if it is written again. A signature leaves the list only
  in the transaction that settles or removes it, which is what lets two
  ingesters sweep side by side during a deploy.
- **That holds for a writer that knows nothing of the sweep.** The list is
  kept by the database and not by the writer, because the one release that
  cannot be trusted to keep it is the one from before the sweep, and that one
  runs beside this one for the length of every deploy that crosses it, and in
  its place after a rollback past it. What such a writer stores behind the
  checkpoint is on the list all the same; what it stores above it is in the
  slots the next run reads. So a rollback past this release needs no step for
  the sweep: it stops, its checkpoint and its list stay, and the ingester that
  has it again goes on from both. What the older release's rebuild makes of an
  address the sweep deleted from is a delay and never a loss ("After a rollback
  past the sweep", below).
- **The checkpoint is a completed slot.** `cursor` is `{"signature", "slot"}`:
  every signature the finalized chain lists for the program in that slot or an
  earlier one is settled, and the next run reads the slots after it. It moves
  once a slot's last transaction is settled, never inside a slot and never
  back, so nothing depends on the order of a slot's transactions in the
  listing. A run reads the cluster's finalized slot first and takes up nothing
  the listing has above it. The first run starts at `deploy_slot`. The slot is
  what a run goes by, and the signature only tells the node where it may end
  the listing: a listing that ended there is asked on for its next entry, and
  read on from it unless that one is in a slot already read.
- **Nothing is skipped.** A transaction the node does not serve, an answer
  without its meta or its inner instructions, or with an instruction that
  cannot be read whole (no program, an account or data the answer does not
  carry, an instruction of the program itself given as names without its
  bytes, or with an event's bytes and not the account that makes it an event:
  the reader passes over such an instruction or takes it for something
  else, and it may have been an event, which a reading that replaces the
  stored one would then delete), another slot or another outcome
  than the listing gave it, an event with no block time (the payload's, the
  listing's, then `getBlockTime`; never an invented one): the run ends there
  with the checkpoint before it, its row says `failed` with the reason in
  `last_error`, and the next run, an interval later, starts from the same
  place. A sweep that passed over what it could not read would have an event
  missing behind its checkpoint, where nothing looks again. This way a sweep
  that is stuck says so. What is already on the list of what is still to be
  asked after does not wait for it: those signatures lie behind the
  checkpoint, so the run asks after them before it ends as `failed`, and a
  transaction that stays unreadable for days holds up the slots ahead of it
  and nothing else. (What the log holds above the checkpoint is left for a
  run that has the whole listing of those slots.)
- **A run is bounded**: about 250 transactions fetched, the listing's oldest
  first, and then, from what is left of the 250, the ones it asks after by
  name. Two things take a run past that number. A slot's transactions are
  never split between two runs, because the checkpoint can only stand between
  two slots: the slot the 250th is in is read to its end, however many it
  holds. And the asking by name has a tenth of the budget whatever the listing
  took (25, so 275 and the rest of that slot), or a backlog of the listing
  would leave a signature the sweep already owes an answer on in the log for
  as long as it lasts. A run that leaves signatures of either kind behind says
  `behind` and is due again on the schedule's next pass, after the other jobs
  had their turn, so a backlog — the first run on a program with a history — is
  read in turns. What it did not get to ask after keeps its place on the list,
  untouched. The asking by name goes in turns: the signatures no run has
  fetched yet, oldest slot first, then the ones fetched for nothing, longest
  ago first (`raffle_sweep_pending.asked_at`), so the ones a node gives no
  last word on cannot take every run's budget ahead of the rest. One the run
  fails on (an answer it cannot read) goes to the back the same way before the
  run ends, or every run would begin with it and end on it. (A run that spent
  its budget and got a last word on none of what it fetched is not due at
  once: it would go round the same list for nothing, so it waits for the
  interval.)
  The block reads are on top of the budget: two requests for each slot a
  signature the node neither knows nor serves is held in, so never more than
  two for each transaction fetched by name, and none on a chain that dropped
  nothing.
  Every turn
  lists all that is still unread to find its oldest 250. That is fine for the
  weeks a program has run before its cluster is turned on, and no way to read
  years: those are `backfill-raffles`' (PIG-159).
- **It is one of the schedule's jobs**: a spawned task like the others, on
  the shared `RECONCILE_RPS` budget, lowered to the 600 s floor by a connect,
  with its own knob, so the NFT reconcile turned off does not turn it off. Its
  state is a row of `raffle_job_state` per program, because `backfill_state`
  is keyed by collection and its schedule waits for every enabled one: devnet
  tracks none. What it writes carries `source = 'reconcile'`. It does not read
  NFTs: its transactions go to the raffles decoder alone.

```sql
-- What the last run did, and where the sweep stands.
SELECT status, cursor, progress, last_error, started_at, finished_at
  FROM raffle_job_state WHERE kind = 'signature_sweep';
```

`progress.corrections` is the drift metric, `recovered + replaced + removed`,
and on a healthy deployment it is 0 run after run. `recovered` is what the
lanes lost; a `replaced` or a `removed` is rare enough to look at each, and the
log line (`warn`) names its signature. `progress.pending` is what the run
had to ask after and got no last word on, and `raffle_sweep_pending` is the
list itself, with when each signature was put there (`flagged_at`) and when a
run last fetched it for nothing (`asked_at`): one that stays run after
run is one the node will neither finalize nor disown, or one in a slot the
node has no block of, which the run's `warn` tells apart: the second kind
goes once a node that keeps that part of the chain's history is asked
(`SOLANA_RPC_URL`). `status = 'running'` with no
`finished_at` is a run under way or one that left a backlog, and `failed` with
the same `last_error` every time is a sweep stuck on one transaction: nothing
past that slot is mended until it is read, so the fix is whatever makes it
readable (another node, a decoder that reads its version), never a quiet step
over it. The row is the run's that began last (`started_at`). Where two
ingesters overlap during a deploy, a run that began before another ends
without writing its outcome there, since that would read as the later run's
end, and that one cut short would leave the job waiting out an interval where
it is due at once. What the earlier run did is in the log, the checkpoint and
the list all the same, and its counters are in its log line (`the row is left
to it`).

**Moving the checkpoint by hand.** The sweep reads a slot once. To have it read
again — a pin that caught up with an upgrade of the program, for the
transactions an older decoder read short — put the checkpoint back, with the
ingester stopped (a run under way writes its own checkpoint over yours):

```sql
-- From the program's first slot: everything is read again, about 250 a run,
-- and what the log already has in full changes nothing.
UPDATE raffle_job_state
   SET cursor = '{}'::jsonb, finished_at = NULL
 WHERE kind = 'signature_sweep';

-- Or from one slot on: the checkpoint goes onto the newest transaction the log
-- has from before it, and where it has none, to the program's first slot.
UPDATE raffle_job_state
   SET cursor = coalesce(
           (SELECT jsonb_build_object('signature', e.signature, 'slot', e.slot)
              FROM raffle_events e
             WHERE e.slot < <the first slot to read again>
             ORDER BY e.slot DESC LIMIT 1),
           '{}'::jsonb),
       finished_at = NULL
 WHERE kind = 'signature_sweep';
```

Both change the checkpoint alone. The list of what is still to be asked after
is a table of its own (`raffle_sweep_pending`) and stays as it is: it names
signatures that may lie behind wherever the checkpoint is put, so leave it
alone. A cursor has both `signature` and `slot` or neither; half a checkpoint
is an error the next run reports.

The second statement takes the signature and its slot from the log, and that
can be a lane's reading of a transaction from a fork, slots before the chain
finalized it. The next run reads from the slot after the checkpoint's all the
same: it does not take the signature for the place the listing reached (the
checkpoint, above), so what the chain has between the two is read too, at the
price of one more request.

**After a rollback past the sweep.** The rebuild of a release from before the
sweep never lowers an address's `applied_slot`: it keeps the greater of the
stored one and the log's newest, the log having only grown until this release.
So an address the sweep took the newest event from, when the older release is
the one that rebuilds it, comes out clean with the deleted event's slot as the
newest one applied. No event is lost by that and no row is wrong. An event
that then arrives at a slot below it is stored, flagged and folded by one more
rebuild, where it would have been applied as it arrived. It ends by itself,
with the address's first event at that slot or a later one, or with the first
rebuild of the address by this release, which sets `applied_slot` to the
newest slot left in the log. To have that at once when this release is back,
flag the addresses whose `applied_slot` is ahead of their log, and the rebuild
task takes them up within its tick:

```sql
UPDATE raffle_addresses a
   SET dirty = true, flagged_at = now()
 WHERE NOT a.dirty
   AND a.applied_slot > coalesce(
           (SELECT max(e.slot) FROM raffle_events e WHERE e.raffle = a.address),
           -1);
```

The ingester stays up for it: a flag is what a write behind an address's
newest slot sets too. Run on the older release it changes nothing that lasts,
since that rebuild leaves the same slot again.

**What it leaves.** The sweep reads what the node lists and serves. A
transaction its `getSignaturesForAddress` omits, which no lane delivered
either, is not in the log, and nothing here finds it. A removal rests on a
finalized block as the node serves it: that the block is the chain's is the
node's word, and nothing here verifies a block (its hash, its leader's
signature). What a block shows is that the chain did not run the transaction
in the slot the log holds it in. If the chain ran it in another slot, that
execution is the listing's to bring, or the answers by name; a node that
omits it from the one and does not know it by the other leaves it missing,
and once the stored execution is removed nothing asks after that signature
again. And a signature in a part of the chain's history the configured node
has no blocks of is never removed by that node: it stays in the log and on
the list until a node that keeps that history is asked. What the log holds is
held against the chain's transactions, never against its accounts: that check
is the snapshot diff's (PIG-156).

`services/ingester/tests/raffles.rs` runs the sweep against Postgres and a
loopback node serving a fake finalized chain: an event no lane delivered, a log
that has everything (not a row or a timestamp changes), a transaction stored
without its first event (all of its events after the sweep,
and the raffle's rows equal to those of the complete log), failed
transactions, a signature the chain lacks, one the listing lacks and the node
serves, each answer a run stops at, a run that ends past a slot with a
signature there still to ask after, deliveries that come after the sweep has
read their slot, a node that answers from behind the slot a signature is held
in, a node without the block of that slot (a hole around it, nothing that old,
a block that lists what the node says it does not know), a slot the chain
skipped shown by the block built past it, a signature the node cannot decide
beside one it can, an answer with an instruction that cannot be read or an
event that is not read as one, a listing that cannot be read with signatures
on the list all the same, a backlog read in turns, what is asked after by name kept within the run's
budget and given its share of it, signatures with no last word, and one the
run fails on, taking turns with the rest, and the schedule running it where
there is a program.
`crates/data-model/tests/raffles.rs` holds the writer to the contract: among
the rest, a bare `INSERT` behind the checkpoint, as a release from before the
sweep would make it, lands on the list, and a signature a delivery added to
after it was verified is not passed as verified.

### First live run (2026-09-03/04, mainnet)

Connected and subscribed with a single filter carrying 17 821 addresses (the
~770 KB subscribe frame is accepted), `rootSubscribe` supplied checkpoints, and
the first reconcile swept 17 820 assets and recovered 4 real transfers from the
gap since the backfill, with matching `ownership_history` intervals and
`integrity_owner_mismatch` empty. `kill -TERM` exited cleanly in under a
second.

That run also found a real bug worth recording: DAS returns `owner: ""` —
an empty string, not null — for 65 of the 17 820 assets. The writer's
`is_pubkey` guard correctly stored NULL, so the reconciliation diff compared
`Some("")` against `None` and re-queried those assets on *every* reconnect
forever. `Asset::owner()` now treats an empty string as "not known", and the
candidate count fell from 65 to 1 — the 1 being a genuine ownership change.

### Deploying it

The `ingester` block is in `.railway/railway.ts` and **has been applied** — the
service has been live since 2026-09-05. Nothing applies that file on merge:
Railway's GitHub integration deploys images and never reads `.railway/`, so a
merge lands the code and leaves project config alone. Merging *does* rebuild
`api` and `admin`, whose watch patterns match `crates/**`.

Merge first, apply second. Merge-first leaves git ahead of Railway, so `plan`
reads `1 to add, 0 to change, 0 to destroy` throughout the window — additive,
and still usable as a drift check. Applying first would leave Railway ahead of
git, where a `plan` from `main` proposes `- Delete service ingester`, and the
service's source is pinned to `branch: "main"`, so its first build would fail
with `no bin target named 'indexer-ingester'`.

1. Merge, and wait for `api` and `admin` to reach a fresh ACTIVE deployment on
   the merge commit. The `admin` redeploy replaces its container, so finish any
   `railway ssh` session first.
2. From a clean `main` checkout, `npm ci` (never `npm install`: `railway` is
   pinned with a caret and the SDK's `postgres()` hardcodes the database image),
   then pin and apply the plan:

   ```sh
   railway config plan --out ~/railway-plans/indexer-$(date +%F).json --verbose
   railway config apply --plan ~/railway-plans/indexer-$(date +%F).json --yes
   ```

   Read every line first; expect only `+ Create service ingester`. Commit before
   pinning — `--source-tree` defaults to `git rev-parse HEAD:.railway`, so an
   artifact built from a dirty tree records a tree you did not plan. Never
   `--confirm-destructive`: it is a whole-run gate, not a per-change one.
3. The moment `apply` returns, set the key:

   ```sh
   printf '%s' '<helius key>' | railway variable set HELIUS_API_KEY --stdin --service ingester
   ```

   `--stdin` keeps it out of shell history, and omitting `--skip-deploys` is
   deliberate — setting a variable triggers a deploy, so this starts the first
   one with the key present. `preserve()` preserves nothing on a service that
   did not exist a moment ago, and the binary requires the key at boot. The
   first build is a cold cargo-chef cook, which is the window; miss it and it
   crash-loops until Railway's default `ON_FAILURE`/10 gives up, and the
   `variable set` redeploy recovers it.
4. `railway config plan --detailed-exit-code` must exit **0**. That zero is the
   acceptance test — committed and live config agree again.
5. Seed the registry: this release changes the registry (now
   `config/mainnet-beta/collections.toml`), and rebuilding the admin image is
   not a seed.

   ```sh
   railway ssh --service admin -- indexer-admin seed --config /app/config/mainnet-beta/collections.toml
   ```

   `spec.rs` derives the subscription from the **database**, not from TOML, so a
   collection that has never been backfilled contributes no addresses. The
   consumer re-polls the registry and hot-swaps the spec, so seed and backfill
   can follow the deploy without a restart.

To back it out: `railway service delete --service ingester` **first**, then
revert on `main`. Deleting the block from `railway.ts` first produces
`- Delete service ingester`, which the abort list forbids applying; reverting
the merge alone rebuilds the service into a `no bin target` failure.

## Reconciliation (ALG-624)

The stream misses things — downtime past the replay window, edge-case
transactions — and this transport has no replay at all, so something has to go
back and look. The ingester reconciles on every `Connected`, and since ALG-624
it also reconciles **on a schedule**: a process that stays connected for a week
would otherwise never reconcile at all.

| | cadence | what it does |
|---|---|---|
| tip probe | `RECONCILE_TIP_INTERVAL_SECS`, default 30 | one `searchAssets` per collection filter, sorted `recent_action` desc — *what changed*, rather than *everything, so we can find what changed*. Disagreeing assets get `apply_state` plus the same recovery walk |
| state sweep | `RECONCILE_INTERVAL_SECS`, default 3600 | `getAssetBatch` / `searchAssets` over every tracked asset → `apply_state` (`upsert_batch` for assets it is discovering); assets that disagree get their signatures walked and replayed as `source = 'reconcile'`; Core departures flip `membership_status`; flagged assets get their intervals rebuilt. Then the chain itself: the mint account of every Token Metadata asset not marked burned is read for its supply, and zero is a burn ([below](#burned-is-read-from-the-mint-pig-343)) |
| deep pass | `RECONCILE_DEEP_INTERVAL_SECS`, default 604800 | the DAS backfill itself — supply, burned assets, attribute changes. It re-fetches only documents whose URI changed, so an unchanged collection issues zero HTTP |

### The tip probe: ask what changed

The sweep answers "what moved?" by reading all 17 820 assets — 23 DAS calls —
to find the five that did. `searchAssets` with
`sortBy: {sortBy: "recent_action", sortDirection: "desc"}` answers it directly.
Measured against this catalogue on mainnet:

| | calls | wall clock |
|---|---|---|
| full sweep (`getAssetBatch` over all 17 820) | 23 | ~20 s local, ~40 s in production |
| **tip probe** (`searchAssets`, newest-acted-on first) | **3** | **~1.4 s** |

Three calls cover four collections: the probe derives its filters from the
registry by `match`ing on `MembershipRule` — `core_collection` and
`tm_collection` by their collection account, `tm_allowlist` by its verified
creator, which is the only collection-wide handle a Token Metadata collection
without a certified collection has — and deduplicates them, because Sol Gang
and Girl Gang share a creator. No slugs, per the data-model rule.

That is what makes a 30-second cadence affordable where an hourly full sweep
was not: ~86k credits a day, ~26% of the Developer plan's monthly allowance.
The interval is one env var if that share is uncomfortable — 60 s halves it.

Two properties it leans on, and their limits:

- **`recent_action` is a tip, not a cursor.** There is no "changed since"
  bound and the order is not stable under concurrent activity, so the probe
  reads one page and never pages through it. It stops after
  `AGREE_STREAK` (20) consecutive assets that already agree; every
  disagreement measured on mainnet sat inside the top 5, so that is roughly a
  4× margin. The full sweep stays as the backstop rather than being deleted.
- **It finds disagreements, not events.** An asset that left and came back
  inside one interval agrees with DAS and stays invisible — exactly the limit
  the sweep already has.

An asset the probe surfaces that has never been crawled has no useful recovery
floor, so it gets a full history walk; that is bounded at 5 per run, because it
is the expensive case and the rest keep their corrected owner until the next
run.

### Burned is read from the mint (PIG-343)

DAS cannot be the authority on burns. It flags an NFT `burnt` when its
*metadata* account is closed, which a Token Metadata burn does and a plain SPL
`burn` does not — and a plain `burn` plus `closeAccount` is what wallet-cleanup
tools send. DAS goes on returning such an NFT unflagged: with an empty owner,
which the sweep rightly reads as "not known" and keeps the stored one, or with
the owner it had before the burn, which the sweep simply agrees with. Either
way there was never anything to correct. On 2026-11-28 the API served **685**
burned pigs as live, each with an owner — 260 Piggy SOL Gang, 381 Piggy Girl
Gang, 44 Pig Mud, some of them burned in 2022 — and `stats.supply` was too high
by that many, with the holder lists to match. The authority check found it, by
reading the mint accounts.

So the sweep reads them too. For every Token Metadata asset not marked burned:
`getMultipleAccounts`, 100 a call, at `finalized` — about 150 calls an hour, 15 s
at `RECONCILE_RPS`. **A supply of zero is a burn, however it was made**, and each
one is settled in two steps:

1. **The event.** The asset's signatures are walked newest first and replayed
   through the live decoder, as for any other candidate, so the burn becomes an
   `activity` row (`source = 'reconcile'`) which closes the open interval, sets
   `burned` and clears the owner — in order. The walk goes back to the asset's
   newest recorded event *and through it*: that transaction is read again,
   because a floor only ever meant "everything the decoder of the day could
   read", and a move and a burn in one transaction is exactly what it could read
   half of.
2. **The fact, once the chain has been heard.** The row is marked burned whether
   or not an event could be written. The walk can find no transaction a burn is
   readable from; it can fail on a *final answer* — a transaction the node
   refuses to serve will be refused again; and a burn can have been stored long
   ago without being *applied* — the writer flags an event whose sender
   contradicts the open interval instead of applying it, and the rebuild
   re-derives intervals, not `burned`, so that asset stayed live with a burn in
   its own timeline.

One case is left alone: **the walk ended without a final answer.** That is
three things:

- the endpoint did not answer — a transport fault or a 5xx that outlasted the
  client's retries, a 429;
- the node answered *not yet*. That is a JSON-RPC error too, but one about the
  node rather than the request: block not available (-32004), node unhealthy or
  behind (-32005), block status not available yet (-32014), minimum context
  slot not reached (-32016), long-term storage unreachable (-32019). The client
  now keeps the code, and `DasError::is_final` holds the list. An unsupported
  transaction version is -32015, and final;
- the database failed under the walk. It commits each transaction it replays, so
  a failure can be confined to one of them and the state write after it would
  still go through.

Nothing final has been learned about the asset in any of these, and marking it
burned would close the only door a later sweep has: a burned asset is not read
by this tier again, the generic walk does not read a transaction again that
something of is on record (so a burn left behind in one is beyond it for good),
and an asset with no recorded history is in no backlog at all. So it stays as the
supply read found it, counted in `burns_deferred`, and the next sweep does all of
this again. The price is one more hour of an answer that was already wrong, on a
run in which something was failing anyway.

The rules it keeps, and why:

- **Only a mint account stating a supply of zero is a burn.** An address with no
  account behind it, an account the node does not read as a token mint, a call
  that fails — those are *unread*, counted (`supply_unread`), retried next
  sweep, and never a burn. `burned` is monotone everywhere in this schema:
  nothing un-burns an asset, so nothing short of the mint saying so may burn
  one. On the wrong chain every mint is missing, which read as a burn would
  empty the catalogue. The read is `jsonParsed`, so the node states what it
  parsed (`spl-token`, `mint`) and no program id enters Rust.
- **A failed read costs the sweep nothing else.** It leaves its mints unread
  and the run finishes. Failing instead would discard the state pass already
  written and — a run that does not finish stays due — repeat it ten seconds
  later.
- **Burns are settled outside the candidate cap.** The candidate list is capped
  at 2 000 and what falls off its end is flagged for an ownership rebuild, which
  is the wrong thing to do to an asset whose only fault is an unrecorded burn.
  The day this was written the list stood at some 1 850, with 685 burns to add.
- **For an asset with no recorded history, only the burning transaction is
  written.** It has no floor, and a third of the catalogue had not been crawled
  when this was written. Walking such an asset's whole life here would store
  every sale it passed as a plain transfer — this path prices nothing — under
  the very `(signature, seq)` the archival crawl wants for the priced row. So
  each transaction is *decoded* first and replayed only if it burns this asset;
  the rest is `backfill-activity`'s. Stopping once a burn had been recorded
  would not be the same: a burn the node no longer has is never recorded, and
  that walk would carry on down the history writing exactly those rows.
- **An owner DAS names for a burned asset is not news.** DAS still attributes a
  plain-burned NFT to its last holder, and neither writer will ever give a
  burned asset an owner. The diff — the sweep's and the probe's — used to call
  that a moved owner every time it looked: a write that changes nothing and a
  walk that finds nothing, per asset, per run, for good. To the probe it is not
  agreement either: such an asset neither resets the streak that ends its walk
  nor counts towards it.

**What it does not do is un-burn.** `burned` only ever goes one way, in every
writer, and the sweep reads the mints of assets *not* marked burned. Should a
mint's supply ever return — a mint authority that can still issue is the only
way — the index would go on showing that asset as burned, and nothing here
would notice. No tracked mint is known to be in that position; taking a burn
back would be a change to the schema's rules, not to this pass.

An asset marked burned with no burn in its timeline is logged by address and
counted (`burns_unrecorded`). If it has recorded history, that history now
contradicts it — an open interval on a burned asset is `integrity_owner_mismatch`
— so the [drift backlog](#the-drift-backlog) retries its walk every sweep. If it
has none, `backfill-activity --address <mint>` completes it, with prices.

**Why not the cheaper trigger.** An empty DAS owner on an asset the database has
an owner for looked like the "token account closed" signal, and reading only
those mints would be a handful of calls instead of 150. It is not reliable: for
some burned NFTs DAS returns the previous owner, not an empty one. This README
has recorded an instance since ALG-626 without knowing it — `J7jnrbnM…` in the
[acceptance table](#acceptance), where the endpoint and DAS agree on 23. All 23
are burned.

Measured against mainnet on 2026-11-30, over 83 of the 685 — at least one from
each of the 54 wallets the indexer attributes them to: the decoder reads the
burn in all 83. The burning transaction was the newest signature naming the
mint for 38, the second newest for 44 (under a Token Metadata resize of the
account in August 2025, which names the mint), and the third for one. The
walk's ceiling is 100.

One thing the burns turned up on the way. The RPC refuses a transaction newer
than the client says it can read, and `getTransaction` said version 0. One of
those 83 burns is a **version-1** transaction, and so is the burn of a pig DAS
*had* flagged, on 2026-10-27: a month later the hourly sweep was still logging
the node's refusal for it. A walk is newest first and stops on an error, so
nothing older than a version-1 transaction was recoverable for its asset
either. Under `jsonParsed` such a transaction reads like any other where the
decoder looks, and both burns decode as burns, so `getTransaction` now asks for
version 1. `getTransactionsForAddress` (the archival crawl) followed in PIG-187,
after a pig had left a marketplace's escrow in a version-1 transaction on
2026-12-16: Helius documents the option for that call, though it has not been
tried against Helius from here. The WebSocket subscription still asks for 0.

### Everything that reconciles is a spawned task

Spawned rather than another arm of the consumer's `select!`.  The `Connected`
reconcile used to be `await`ed inline, which stalled event handling for the
length of a sweep — on a transport with no replay, every event that arrived in
that window was lost, which is the failure the reconcile exists to repair. A
reconnect storm made it self-defeating. It now spawns, one at a time (a connect
arriving while a sweep runs rides the one in flight), and the task is aborted if
the consumer's run ends, so the supervisor can never leave two sweeping at once.
Abandoning mid-run is safe for the same reason the scheduler's is: every step
commits its own transaction and `finished_at` is written only on completion.
`.railway/railway.ts` budgets the connections for it. That budget went from 3
to **5** with this change: three things can now hold a connection at once (the
live writer, the spawned reconcile, and the scheduler's probe or sweep), plus a
Core mint's background attribute hydration, plus a spare. Changing it needs
`railway config plan` then `apply`, per environment — a merge applies nothing.

Due-ness lives in `backfill_state.finished_at`, not an in-memory timer, because
the supervisor restarts the consumer with a backoff and a flapping ingester
would otherwise either never reconcile or reconcile constantly. A job with no
record is **seeded** as "finished now" rather than treated as due, so a fresh
deploy does not kick off a full deep pass a minute after boot.

### Where a sweep's time actually goes

Every run records `enumerate_ms` / `write_ms` / `recover_ms` alongside
`duration_ms`, because "the sweep is slow" is otherwise unanswerable after the
fact — the state pass and the recovery walk have completely different cost
drivers and only one of them is fixed by reading fewer assets. Same catalogue,
same machine, before and after this change:

| phase | before | after |
|---|---|---|
| enumerate (DAS) | ~40 s, 19 serial calls, one `getSlot` per collection | **4.3 s** — `buffer_unordered` at 6, one `getSlot` for the whole run |
| write | included above, plus a read of all 17 820 metadata documents | **0.3 s** |
| recover | — | 28.8 s |
| **total** | **40.9 s** | **33.9 s** |

The state pass is now ~4.6 s. What remains is the recovery walk, and it is
**rate-bound, not slow**: ~275 `getSignaturesForAddress` + `getTransaction`
calls at the 10 req/s DAS ceiling is ~28 s by arithmetic, and parallelising it
would buy nothing. It is also no longer on any critical path — the sweep is
spawned, and freshness comes from the 30-second probe.

The read that disappeared is worth naming. The sweep used to load every stored
metadata document each pass, purely so `merge` would not hand `upsert_batch` a
`None` document and blank re-hosted metadata. `assets::apply_state` cannot touch
those columns at all — it is a narrow `UPDATE` over owner, `owner_slot` and
`burned`, with the same `owner_slot >` guard and the same no-op semantics — so
for an asset we already know the question does not arise. Only assets the sweep
is *discovering* still go through `merge` + `upsert_batch`, and those are rare
enough that reading documents for just them costs nothing.

**Do not reach for `upsert_batch` from a state-only caller.** It writes `name`,
`symbol` and `metadata_uri` unconditionally (only `image_uri` and
`metadata_source_uri` are coalesced), so a caller that never fetched a document
would blank exactly the metadata the operator re-hosted. That is why
`apply_state` exists.

### The drift metric

Every run records itself per collection under `backfill_state`
(`kind = 'reconcile'` and `'reconcile_deep'`) — the column comment reserved it:
*"Counters for logs/metrics (processed, corrections-per-run, ...)"*.

```sh
psql "$DATABASE_URL" -c "SELECT c.slug, s.finished_at, s.progress->>'corrections' AS corrections, \
       s.progress->>'burned_on_chain' AS burned_on_chain, s.progress->>'supply_unread' AS supply_unread \
  FROM backfill_state s JOIN collections c ON c.id = s.collection_id \
 WHERE s.kind = 'reconcile';"
```

`corrections` is deliberately the same definition the backfills use for
`--expect-unchanged` — rows the sweep changed, plus activity the recovery had
to write — so "corrections trend to zero" and "re-running changes nothing" are
one claim measured one way. On a healthy stream it is 0; a spike means the
stream is losing events, and `overflowed` means more than 2 000 assets
disagreed at once. That is ALG-628's alert predicate, alongside the existing
`now() - ingest_state.updated_at > 2 min`.

`burned_on_chain` sits next to it and is the other half of it: assets the run
found *not marked burned* while their mint supply is zero. It is a statement
about state and nothing narrower — the burn's event may be missing, or it may
be on record and never have been applied. It is counted before the run settles
them, so one dropped burn reads `1` for one sweep and `0` after. **It should
stay at 0**, and it is the one miss `corrections` could never show, because DAS
does not show it to the sweep. Three numbers qualify it:

- `burns_unrecorded` — of those, the ones now burned with **no burn event** in
  their timeline. This is the missing-event number, and the log names each
  asset.
- `burns_deferred` — of those, the ones left untouched because their walk ended
  without a final answer. They are in `burned_on_chain` again next sweep.
- `supply_unread` — mints the run could not read at all, which says how far a
  `burned_on_chain` of zero can be trusted.

`contradicted` counts events a walk decoded and did not write because the rows
stored for their signature are another reading of it (see
[Live pipeline](#live-pipeline-alg-623)). Not a correction; never silent.

Each run also snapshots the integrity views, so `integrity(owner=… allowlist=…
symbol=… dirty=…)` in the log is the same number `SELECT count(*) FROM
integrity_owner_mismatch` gives. A non-zero owner count that the sweep cannot
clear means the stored activity is genuinely incomplete — re-crawl that asset
with `backfill-activity --address <mint> --reclassify`.

### Self-healing, and its limits

An asset the writer flagged `ownership_dirty` (an event that arrived out of
order, stored but not applied) has its intervals re-derived by the sweep. Over
`MAX_CANDIDATES` (2 000) disagreeing assets, the sweep is still written, the
first 2 000 are recovered and the rest are flagged dirty for the next run — the
cursor keeps advancing on purpose, because holding it back would replay an
ever-growing span of history without ever catching up.

What it still cannot recover is unchanged from ALG-623: an ownership round-trip
inside one gap (the state diff sees no change), and a transaction that never
names the asset. Neither invents an activity row.

### The recovery floor is per asset — and once was not

Tier 2 walks a candidate's signatures newest first, down to a floor. That floor
is **the asset's own `last_activity_slot`**: "walk back to the last event we
already recorded for it". The floor's own slot is walked as well, except for the
transactions something of is on record (PIG-187): a pig can be listed and bought
in one slot, and with only the listing recorded, a walk that stopped short of
that slot would leave it with the marketplace, sweep after sweep. Of those
nothing is missing that the decoder of the day could read, because what a
transaction says of an asset is stored whole or not at all.

It used to be the *stream cursor*, and that made the whole tier a no-op. The
on-connect sweep passes the pre-restart cursor, which is correct — but the
scheduled sweep passes the live one, which on a healthy ingester is *now*. A
transfer the WebSocket dropped is by definition older than now, so the walk
returned on its first comparison. Tier 1 kept patching `assets.owner` from DAS
while tier 2 recorded nothing, so the owner column was right, the timeline was
empty, and `integrity_owner_mismatch` climbed monotonically. In production it
went `0 → 288 → 554 → 884 → 1050` over four hours with every sweep logging
`signatures=0 recorded=0`, and it was found only because someone moved a pig and
noticed the transfer never showed up.

Two consequences worth keeping:

- **`from` is not a floor.** It is recorded in `backfill_state.cursor.from_slot`
  so a run says what it resumed from, and that is all. `reconcile::run` says so
  in its doc comment; do not re-couple them.
- **An asset with no recorded activity falls back to the cursor**, not to 0.
  35% of tracked assets were in that state when this was written, and every
  asset of a newly added collection is, so walking each one's full history
  inline would turn an hourly sweep into an archival crawl. That is
  `backfill-activity`'s job, not the sweep's. Today the backfill has covered the
  catalogue ([Coverage](#coverage-pig-187)).

### The drift backlog

Once tier 1 patches an owner, the asset stops disagreeing with DAS — so it is
never a candidate again, even though its timeline still contradicts its owner.
The sweep therefore also folds in `activity::drifted_assets`: exactly
`integrity_owner_mismatch`, assets whose open ownership interval names someone
other than `assets.owner`. That is what makes the metric converge rather than
plateau, and `indexer-admin backfill-activity --drifted` drains the same set on
demand:

```sh
indexer-admin backfill-activity --drifted --limit 500
```

The predicate is defined once, in `data-model::activity::drifted_assets`, and
read by both — the discipline `owner_agrees` already states: the metric and the
repair must not be able to drift apart. It deliberately excludes "has an owner
and no history at all", which means *not crawled yet*, not *drift*.

**For months the sweep drained none of it.** Measured locally against the real
catalogue in September: 53 drifted assets, 236 signatures walked, 222
transactions replayed, `recorded=0`, `recover_ms=28819`. The explanation given
here was a move that cannot be seen from the mint address, which is what
`recover_asset` walks: a plain `spl-token` transfer between two existing token
accounts names neither the mint nor a wallet. For a few assets that is so. For
most, the walk fetched the very transaction and the decoder read nothing in it,
because the pig had changed hands together with its token account
([Live pipeline](#live-pipeline-alg-623)). On 2026-12-21 the backlog stood at
1 247, and of 60 of them looked at, 56 end on their owner once hand-overs are
read (PIG-187). So the sweep now drains most of it by itself.

The other four are left to the crawl. Two had moved where only a token account
shows it, which is where the crawl looks next, and two in a transaction that was
already stored under an older reading. That takes `--reclassify`, as the 2021
history of these pigs does anyway ([Coverage](#coverage-pig-187)):

```sh
indexer-admin backfill-activity --drifted --reclassify --limit 500
```

A backlog of such moves shows up as a sweep that spends its whole rate budget and
reports `recorded=0`. `recover_ms` next to `corrections` is how you tell that
apart from a sweep that is genuinely busy — and a `recorded=0` that does not go
away is worth a look at one of the transactions it walked, which is how this one
was found.

## Webhooks (the second transport)

The Enhanced WebSocket loses live updates: no `fromSlot`, no cursor, no delivery
guarantee, so `ResumeFrom::Slot` is only a floor and every reconnect is a
permanent hole. Production watched `integrity_owner_mismatch` climb 1216 → 1659
overnight on a single reconnect in twelve hours. Helius webhooks move delivery
off a socket this process has to stay glued to and onto Helius's own retries.

**Both transports can run at once**, selected by `INGEST_TRANSPORTS`. They
write through the same signature-keyed idempotent `activity::record`, so double
delivery is already a no-op — which is what makes the WebSocket's loss rate
*measurable* instead of assumed. Production ran both from 2026-09-05 and now
runs `webhook` alone: the WebSocket was retired by the cutover under *Deciding
when to retire the WebSocket*, set in the dashboard, and `railway.ts` says so
since PIG-116. Devnet runs whatever production runs.

| | transport | cursor | what it costs |
|---|---|---|---|
| `ws` | `transactionSubscribe` | `helius-ws:mainnet` | included in the plan |
| `webhook` | `POST /webhooks/helius` → `webhook_inbox` → drain | `helius-webhook:mainnet` | 1 credit/event + 1 `getTransaction` |

The cursor keys carry the cluster: `…:devnet` on a devnet deployment (see
**Clusters**). A webhook is registered per environment too — with the type
that watches its cluster (`raw` or `rawDevnet`), pointing at that
environment's `WEBHOOK_URL`, with that environment's own
`HELIUS_WEBHOOK_SECRET` — through the one management API every cluster shares.
Devnet's receiver is up at
`https://ingester.devnet.indexer.piggygang.net/webhooks/helius`. Its webhook is
not registered yet (PIG-139), so its inbox stays empty until then.

### Be honest about what this buys

Helius's own product table marks webhooks **Replay ❌** and scopes them to
*"low-volume integrations"*, naming LaserStream gRPC as the option for
*"indexers"* — which is Business-tier ($499/mo) and out of scope. Their retry
policy is documented two incompatible ways: the FAQ says three retries a second
apart, after which *"the event is permanently lost"*; the API index says
exponential backoff for 24 hours. Ordering is never stated anywhere.

So the gain is real but narrower than "gapless": the loss window shrinks from
*the whole reconnect gap on a socket we must stay connected to* to *our endpoint
being down for more than a few seconds*, and delivery stops depending on the
ingester holding a connection. **The tip probe and the sweep stay load-bearing.**

### Why the drain re-fetches every transaction

A raw webhook delivers `encoding: "json"` instructions:

```json
{ "accounts": [0, 1, 2], "data": "3GyWrkssW12wSfxjTynBnbif", "programIdIndex": 10 }
```

`crates/ingest/src/decode.rs` needs `jsonParsed` — a string `programId`, string
`accounts`, and `parsed.{type,info}`. Given index form it matches nothing and
returns `Decoded::default()`: **no error, no log, no panic, just `recorded=0`
forever with healthy-looking output.** That is pinned by
`a_raw_webhook_payload_decodes_to_nothing`, which asserts both halves — the raw
shape decodes to nothing, the `getTransaction` shape decodes to an event.

So the webhook is a *trigger*, not a data source: the drain takes the signature
and re-fetches with `getTransaction`, the same call `reconcile::recover_asset`
already makes in production. One extra credit per event, correct regardless of
whether `encoding: "jsonParsed"` turns out to be honoured on webhooks (the docs
do not say, and the SDK hints it is not), and **zero changes to the decoder**.
The raw body is stored anyway — it is the forensic record, and the input a
future index-form decoder would read instead of re-fetching.

### The invariants worth knowing

- **A 200 means the row is committed.** The handler hands its batch to a writer
  task on the main runtime and *waits for the reply*. An optimistic ACK would
  reintroduce the loss window the inbox exists to close.
- **The handler never touches Postgres.** A connection opened on an actix worker
  breaks when that worker's runtime is dropped, and actix restarts faulted
  workers. The writer task is the only thing in the HTTP path with a pool.
- **The checkpoint is a watermark, never the chain tip**:
  `LEAST(min(pending slot) - 1, max(processed slot older than the grace window))`
  — the highest slot below which nothing is still owed. A stuck row *pins* the
  cursor, which is correct and monitorable. It is never `0`: a persisted zero
  would make `seed_cursor` return `Some(0)` and turn the sweep's fallback floor
  into a full archival crawl.
- **Claiming is `FOR UPDATE SKIP LOCKED` + a lease** — for the rolling-deploy
  overlap and for crash recovery. The attempt cap is no part of it: whatever is
  pending gets another attempt, and a row is given up on for what came of one,
  never for its count. That may be from a higher cap, or from an ingester from
  before `count_attempt`, which charged a claim's whole batch.
- **An attempt is counted when the row's fetch is over, not when the row is
  claimed** (`count_attempt`), and what was fetched has a whole lease to be
  written in. A claim takes a batch, and an NFT write that fails ends the run in
  the middle of it. Counted at the claim, one delivery that fails every time
  would spend the attempts of everything behind it in the batch, untried.
- **A rate limit is no attempt.** It is about Helius, not about the row it hit,
  so nothing is counted for it. Counted before the fetch and given back after,
  it would still cost the row one whenever the giving back failed.
- **A row that fails at the cap is given up on, and an attempt past the cap
  settles its row in advance**: given up on as of the end of its lease, unless the
  attempt succeeds. A row gets there when nobody settled its attempt at the cap —
  the run ended at it, its process was killed, or the update that should have
  retired it failed — and it may go the same way again. Left pending it would be
  re-claimed forever *and* pin the watermark. The watermark waits for that lease
  and no longer: until then the attempt may be under way, in the other drain of a
  rolling deploy.
- **What was given up on is kept, and can be tried again**, for
  `WEBHOOK_RETAIN_DAYS`. `gave_up` counts it and `last_error` says why. Once the
  reason is gone, each row costs one `getTransaction`:

  ```sql
  UPDATE webhook_inbox
     SET id = DEFAULT, processed_at = NULL, claimed_at = NULL, attempts = 0
   WHERE processed_at <= now() AND last_error IS NOT NULL;
  ```

  A `processed_at` still to come is an attempt past the cap that may be under
  way: pending until then, for `gave_up` as for the watermark.
- **A failure settles a row only while its claim stands.** A worker that
  outlived its lease may still be at a row another has claimed since, and its
  failure says nothing about that attempt. Its success does settle the row: the
  event is written, whoever wrote it.
- **Reopening a row gives it a new `id`**, in both statements that do it, so it is
  always fetched again: a worker still at an attempt from before can't settle it
  either way. It also puts the row behind the deliveries already waiting.
- **A list no webhook holds stops nothing here.** Helius caps one webhook at
  100,000 addresses, and `indexer-admin webhook` refuses a longer list. The
  drain says so in the log and goes on with what the registered one delivers.
- **A row is retired when the consumer is done with it**, not when it was handed
  over, but for one past the cap (above). One it hands back keeps its claim, so
  the next try waits out the lease instead of spending the attempts in seconds on
  a database that needs a minute.

### Standing it up

The order matters. One step costs 100 credits every time you redo it, and one
ordering mistake takes the ingester down:

1. **Set `HELIUS_WEBHOOK_SECRET` in the dashboard *before* the apply.** With
   `webhook` in `INGEST_TRANSPORTS` and no secret, the ingester **fails to
   boot** — `serve()` calls `required_webhook_secret()?` and a config error is
   fatal by design. That used to be survivable; now that `/health` gates the
   deploy, it fails the deploy instead. `preserve()` cannot help here: it
   preserves nothing on a variable the service does not have yet, which is
   exactly the state a first apply is in.
2. **Create the domain — IaC cannot.**
   `railway domain ingester.indexer.piggygang.net --port 8080 --service ingester`,
   then point DNS at it. See *The IaC option surface* above for why, and why the
   port is fixed. List it in `railway.ts` afterwards (`ingesterDomain` in
   `ENVIRONMENTS`). Its absence is neither a deletion nor a diff (on
   2026-11-16, `plan` showed no change for this live domain while the file left
   it out), so the line is documentation.
3. `railway config plan` → `apply` for the healthcheck, `INGEST_TRANSPORTS`
   and the connection bump.
4. Confirm the endpoint is actually reachable *before* spending credits:
   ```sh
   curl -s https://ingester.indexer.piggygang.net/health
   curl -s -o /dev/null -w '%{http_code}\n' -X POST \
     https://ingester.indexer.piggygang.net/webhooks/helius \
     -H 'Authorization: Bearer wrong' -H 'Content-Type: application/json' -d '[]'   # 401
   ```
5. Only then register the webhook.

### Registering it

The dashboard caps at 25 addresses and we track ~17 100, so registration is the
API, which means the subcommand:

```sh
indexer-admin webhook --dry-run     # lists, diffs, calls nothing, costs nothing
indexer-admin webhook               # creates or updates (100 credits)
```

It needs `HELIUS_WEBHOOK_API` — no longer defaulted, since PIG-113 — alongside
`HELIUS_API_KEY`, `WEBHOOK_URL` and `HELIUS_WEBHOOK_SECRET`, and prints the
cluster, the webhook type and the API host before it lists anything. On
Railway the `admin` service carries all four (the secret as a reference to the
ingester's, since PIG-139), so over `railway ssh` the command needs one flag, in
either environment: `--raffles`, with the absolute path of the file it also reads
(below).

**The cluster is the webhook's type, not the host.** Helius manages webhooks
per account through one API, `api-mainnet.helius-rpc.com`, for every cluster
(its `api-devnet` host answers 404 for `/v0/webhooks`), and a webhook watches
devnet only when it is registered as `rawDevnet`. The subcommand takes the
type from `SOLANA_CLUSTER`, and a registered webhook of the other type counts
as a change: a `raw` webhook over devnet addresses watches mainnet for them
and delivers nothing, with every signal green. One account means one list, so
`list` returns every environment's webhooks; the subcommand picks its own by
`WEBHOOK_URL`.

**The raffles program is on the list too** (PIG-149), where the cluster's
`raffles.toml` names one: the subcommand reads `config/<SOLANA_CLUSTER>/raffles.toml`
from its working directory, or the file `--raffles` names — over `railway ssh`
the absolute path, `/app/config/<cluster>/raffles.toml`, for the reason `seed`
takes one. A missing file stops it before anything is written (`--delete`
aside, which needs none). A registry with no tracked address is
enough when the program is there — devnet's four collections are disabled
placeholders — and a list with neither is refused.

**Check which program it read before it writes.** `admin` and `ingester` deploy
separately, and the file is in both images: an admin still on the image from
before the program was turned on reads that image's valid `deployed = false`,
and its sync leaves the program out, or takes it off the list again, with
nothing failing. So run it with `--dry-run` first. The line
`raffles <path> — program <id>` must name the id the ingester logged when it
started (`raffles program: <id> …`), and not say `not deployed on this
cluster`. After the sync, `--expect-unchanged` with the same line confirms what
is registered. A sync that puts the program back brings only the deliveries to
come: the program's transactions of the gap are the signature sweep's (PIG-120).

Every Helius webhook mutation costs 100 credits **and rewrites the whole address
list**, so it lists first, diffs, and writes nothing when nothing changed.
`--expect-unchanged` makes that a CI-style assertion.

**Address-list drift is the failure mode to watch.** The WebSocket rebuilds its
subscription from the registry every 300 s; a webhook's `accountAddresses` is
server-side state with no refresh, and a drifted list looks perfectly healthy —
200s, no errors, a quiet inbox — while delivering nothing for the assets it no
longer covers. Both sides derive from one function, `registry::watched` — the
tracked addresses plus the cluster's raffles program — so re-running the
subcommand after a backfill is the whole remedy.

### Deciding when to retire the WebSocket

**Coverage, not wins.** The WebSocket wins nearly every race — it is sub-second,
while the webhook path is a poll plus a re-fetch — so `source = 'webhook'` counts
stay small even if webhooks are perfect. The number that must reach zero is the
other one, `missed`, for the NFTs and for the raffles program apart, whose
events are in a log of their own:

```sql
-- Events the WebSocket recorded, and those of them the webhook never even
-- delivered.
SELECT 'nft' AS events, count(*) AS recorded,
       count(*) FILTER (WHERE NOT EXISTS (
         SELECT 1 FROM webhook_inbox w WHERE w.signature = a.signature)) AS missed
  FROM activity a
 WHERE a.source = 'live' AND a.block_time > now() - interval '7 days'
UNION ALL
SELECT 'raffles', count(*),
       count(*) FILTER (WHERE NOT EXISTS (
         SELECT 1 FROM webhook_inbox w WHERE w.signature = e.signature))
  FROM raffle_events e
 WHERE e.source = 'live' AND e.block_time > now() - interval '7 days';

-- And the queue's own health: a pending count that only grows means the drain
-- is behind, or stuck behind a poison row, and `gave_up` is what was delivered
-- and never processed, so it has to be zero too, or each row accounted for.
SELECT count(*) FILTER (WHERE processed_at IS NULL OR processed_at > now()) AS pending,
       count(*) FILTER (WHERE processed_at <= now() AND last_error IS NOT NULL) AS gave_up
  FROM webhook_inbox;
```

A `missed` of zero is evidence only beside a `recorded` that is not: where the
raffles program is deployed, a week without a raffle event proves nothing about
its deliveries, and the socket stays until there was one. `webhook_inbox::coverage()`
counts the misses and the queue in Rust. Retention must outlast the evaluation
window — pruning processed rows early deletes the evidence.

And it is evidence of what was delivered, not of what the lane read in it. The
two lanes write one raffles log, and an event is there once either has read it:
a delivery the webhook lane reads fewer events from than the socket did is
retired without an error, and neither query shows it. For an NFT the reconcile
makes up for such a reading; for the program the signature sweep does
([The raffles signature sweep](#the-raffles-signature-sweep-pig-120)): it reads
every finalized transaction of the program again, adds what the log lacks and
replaces a reading that contradicts it. So a cluster that has the program no
longer keeps the socket for the program's sake, once its sweep has caught up
and has nothing left over:

```sql
SELECT status, finished_at, progress->>'through_slot' AS through,
       progress->>'corrections' AS corrections,
       progress->>'pending' AS no_last_word,
       (SELECT count(*) FROM raffle_sweep_pending) AS to_ask_after,
       (SELECT count(*) FROM raffle_addresses WHERE dirty) AS to_refold
  FROM raffle_job_state WHERE kind = 'signature_sweep';
```

That is `done` with a recent `finished_at` and a `through` near the cluster's
finalized slot; `no_last_word`, `to_ask_after` and `to_refold` all 0, since a
run is `done` with signatures still to ask after and with addresses its
corrections left for the rebuild; and `corrections` 0, or each one accounted
for. Read it over several runs with no deploy among them: while two ingesters
overlap, the row is the run's that began last, and a run that began before it
leaves its counters in its own log line and not there. After the cutover,
`recovered` in that row is the webhook lane's loss for the program, measured
run by run.

Cutover is then `INGEST_TRANSPORTS=webhook`, with no code change. Expect
`ownership_dirty` to rise *after* the cutover rather than during the dual run
(the WebSocket was winning the races and hiding the reordering) and to be drained
by the sweep; if it rises and does not drain, `RECONCILE_INTERVAL_SECS` comes
down.

### Is the ingester alive? — the runbook

Since the webhook transport it binds `$PORT`, so it has `/health` and a domain —
but that only proves the *process* is up. `/health` is liveness-only by design
(no DB ping, so a Postgres blip cannot block a cutover), and it says nothing
about whether either transport is ingesting. Silence in the logs is normal too:
a healthy ingester prints nothing between subscribing and the next sweep. So
"alive" is still a question you answer from the database, not from the process:

```sh
railway status                                                          # → "- ingester: ● Online"
railway logs --service ingester --environment production -d -n 200     # -d = this deployment, -n = no streaming; devnet likewise
```
```sql
-- Alive and receiving roots? `updated_at` moves on every checkpoint even when
-- the slot does not, so this is a heartbeat. Over ~2 min means wedged.
SELECT stream, last_processed_slot, now() - updated_at AS age FROM ingest_state;

-- Disagreeing with itself? All zeroes is healthy.
SELECT (SELECT count(*) FROM integrity_owner_mismatch)     AS owner_mismatch,
       (SELECT count(*) FROM assets WHERE ownership_dirty) AS dirty,
       (SELECT count(*) FROM integrity_rarity_broken)      AS rarity_broken;

-- What the last sweep actually did. `signatures = 0` with `candidates > 0` is
-- the shape of a recovery that is not recovering; a large `recover_ms` with
-- `recorded = 0` is the shape of a drift backlog the sweep cannot see.
SELECT collection_id, progress, finished_at
  FROM backfill_state WHERE kind = 'reconcile' ORDER BY finished_at DESC;

-- Is the fast path running? The probe is the freshness knob, so this is the
-- one to watch after a deploy. `stale` is what it corrected.
SELECT progress->>'scanned', progress->>'stale', progress->>'duration_ms',
       finished_at
  FROM backfill_state WHERE kind = 'reconcile_tip' ORDER BY finished_at DESC;

-- The raffles signature sweep, where the cluster has the program (no row
-- where it has none). `corrections` should stay 0; `failed` with the same
-- `last_error` run after run is a sweep stuck on one transaction; and a
-- `to_ask_after` that never empties is a signature the node will neither
-- finalize nor disown.
SELECT status, cursor->>'slot' AS checkpoint, progress->>'corrections' AS corrections,
       (SELECT count(*) FROM raffle_sweep_pending) AS to_ask_after,
       last_error, finished_at
  FROM raffle_job_state WHERE kind = 'signature_sweep';
```

```sql
-- Is Helius delivering anything new? A healthy lane and a dead one look the same
-- from inside: 200s when asked, no errors, a quiet inbox, a heartbeat that keeps
-- moving. Only the arrivals differ. `received_at` is when a signature was FIRST
-- filed — a redelivery of one already stored changes nothing — so this is the
-- last new signature, not the last request. (Rows are pruned after
-- WEBHOOK_RETAIN_DAYS, so "no rows" means none for that long.)
SELECT max(received_at) AS last_new_signature, count(*) AS retained FROM webhook_inbox;
```

Railway's HTTP log for the service is the record of every delivery, repeats
included — `POST /webhooks/helius` with a `200` — and needs no database.
`indexer-admin webhook --dry-run` says what Helius has registered, for free.

That check exists because the lane was found silent. On 2026-11-30, looking for
two burns the indexer had no row for (PIG-343): the HTTP log, which reached back
to 2026-11-04, held not one `POST /webhooks/helius` from Helius; the consumer
that ran from 2026-11-16 to 2026-11-22 exited reporting `events=0`; and the
lane's cursor had not moved past a slot from 2026-09-07. With the WebSocket
retired, the tip probe and the sweep were the only things recording activity.
They did record it — which is why nothing looked wrong — except for the one
kind of change DAS never shows them: a plain burn. The 685 are of three kinds:
burns older than the indexer, which the first backfill took from DAS as live;
the move-and-burns of 2026-09-12, which would not have decoded had they been
delivered; and plain burns since, which nothing delivered. The logs do not say
why Helius stopped; `indexer-admin webhook --dry-run` is where to look first.

Nothing alerts on any of this yet — ALG-628 owns that, and the predicates above
are the ones it should use.

### Verified end to end (2026-09-05, mainnet)

With `RECONCILE_INTERVAL_SECS=60`, an asset's owner was corrupted by hand to
simulate a dropped transfer. The boot sweep read clean (`swept=17820
candidates=0 corrections=0`); the next scheduled sweep logged

```
scheduled reconcile finished: swept=17820 candidates=1 corrections=1 ...
scheduled reconcile corrected piggy-sol-gang: 1 change(s) — updated=1 ...
```

the asset was back to its true owner, `backfill_state` carried
`candidates=1, corrections=1` for that collection and 0 for the other three,
and the following sweep was back to `corrections=0`.

## Browse API (ALG-625)

The registry, the grid and the facet sidebar — the browse half of the frozen
contract. Every SQL statement lives in `indexer-data-model`
(`browse.rs`, `facets.rs`, `stats.rs`); `services/api` holds the DTOs, the
query parsing and the HTTP concerns, so the queries stay testable without an
HTTP stack.

```sh
cargo run -p indexer-api    # :8080
curl -s 'localhost:8080/v1/collections/piggy-sol-gang/facets' | jq '.total'
curl -s 'localhost:8080/v1/collections/piggy-sol-gang/nfts?trait%5BBackground%5D=Red&sort=-activity' | jq
```

### Filters, and why the grid and the sidebar cannot disagree

`?trait[Background]=Pink&trait[Background]=Blue&trait[Head]=Crown` — repeating a
type ORs its values, distinct types AND together. Brackets may be literal or
percent-encoded; the Explorer's serializer sends one and CI sends the other, so
both are parsed. `web::Query` cannot represent this at all (it collapses
repeated keys), so the raw query string is parsed directly.

The page query, the filtered `total` and the facet counts are all bound from
one place — `facets::binds` — and the page and the total share a single
`FILTERED_BASE` SQL fragment. That is what makes "the grid and the sidebar
never disagree" structural rather than a thing to remember. Verified on the
real collection: under a three-value filter, `facets.total` is 1105 and paging
the grid to exhaustion yields exactly 1105 distinct addresses over 12 pages.

Facet counts are **disjunctive**: each trait type is counted with its own
filter removed and every other filter applied, so adding a second value inside
a type is never a dead end. `total`, by contrast, applies every filter — two
predicates in one response, which is what the sidebar needs.

Unknown input is never a 4xx, so a bookmarked URL survives a metadata refresh.
An unknown trait **type** yields an empty page and `facets: []`; an unknown
**value** still counts its type as selected, so it matches nothing and every
other type's counts collapse to zero while its own values stay visible.

### Pagination

Keyset, never offset. `ORDER BY` matches an `assets_browse_*` index expression
exactly, including the NULL sentinels (`coalesce(number, 2147483647)`,
`coalesce(last_activity_slot, -1)`) that exist so a cursor cannot lose the NULL
rows. The page asks for one row more than it needs, so `hasMore` is never a
`COUNT`.

Cursors are base64url and opaque by contract, carrying
`{v, s, k, f}` — version, sort, the `(key, id)` tuple, and a fingerprint of
collection + sort + filters + `q`. The fingerprint is what makes "valid only
for the sort and filter set that issued it" enforceable: change a filter and
the cursor is `400 invalid_cursor`, which the contract calls a normal
recoverable condition rather than an outage.

### Caching, validators and CORS

Every response carries a weak `ETag` and a short `Cache-Control`;
`If-None-Match` gets a `304` with the validators repeated. A small in-process
TTL cache sits in front, hand-rolled rather than pulling in a cache crate — the
key space is four collections times a handful of filter combinations. Latency
is not the motive (see below); the shared five-connection pool is.

CORS is `Access-Control-Allow-Origin: *`, GET/HEAD only, no credentials. The
API is public, unauthenticated and read-only, so an allowlist protects nothing
and would break on every Explorer preview deployment, which gets a fresh origin
per push.

`X-RateLimit-*` and `429` are declared in the contract but **not implemented**:
the headers are not `required`, so omitting them conforms, and advertising a
limit nothing enforces would not. ALG-628 owns it.

### Performance (acceptance: p95 < 150 ms)

`indexer-admin bench --slug piggy-sol-gang` now gates on **p95** rather than
p50 and times the browse page alongside the facet query. Measured on the real
collection (10 000 assets, 90 000 attribute rows, release, 200 iterations):

| scenario | facets p50 | facets p95 | page p95 |
|---|---|---|---|
| no filters | 22.1 ms | 24.2 ms | 0.6 ms |
| two trait types | 23.5 ms | 25.0 ms | 2.3 ms |
| three types, one rare | 21.0 ms | 22.8 ms | 26.5 ms |
| text search | 6.1 ms | 6.8 ms | 1.5 ms |

Roughly 5× headroom against the 150 ms target. Note the default iteration count
moved from 20 to 200: p95 is nearest-rank, so at 20 samples it was just the
maximum.

### Conformance

Two gates, from both sides of the same three URLs. The `openapi` CI job mocks
the contract with Prism and proves it is servable; the `check` job now runs
Prism in **proxy** mode in front of the real binary, validating each response
against the schema. And because Prism ignores the `trait` parameter entirely,
filter wiring is only ever testable in Rust — `services/api/tests/browse.rs`
covers AND/OR, the two unknown-input behaviours, cursor validity, `304`, facet
ordering, and that a disabled collection (every `bench-*` fixture) is a `404`
rather than something the public API will happily browse.

## Detail API (ALG-626)

The other seven paths, which complete `/v1`: one NFT, its timeline, its
ownership history, a wallet portfolio, the collection feed, the holder list and
search. Same layering as the browse half — every statement lives in
`indexer-data-model` (`nft.rs`, `timeline.rs`, `wallet.rs`, `search.rs`, and
`stats.rs` for the ranking), `services/api` holds only DTOs and HTTP concerns.

```sh
curl -s localhost:8080/v1/nfts/<mint> | jq '.ownership, .mint, .activitySummary'
curl -s 'localhost:8080/v1/nfts/<mint>/activity?kind=sale&limit=10' | jq
curl -s 'localhost:8080/v1/wallets/<wallet>/nfts' | jq '.totalCount, .collections'
curl -s 'localhost:8080/v1/search?q=%231' | jq '.interpretedAs, .route'
```

Four indexes created back in the activity migration existed for exactly these
reads and had no consumer until now: `activity_asset_timeline`,
`ownership_history_asset`, `ownership_history_open` and
`assets_owner_collection`. The one new index (migration 7,
`activity_collection_slot`) is the collection feed's: it orders by `(slot, id)`
and neither existing index could serve that — `activity_collection_time` orders
by `block_time`, and `activity_collection_kind_slot` puts `kind` ahead of
`slot`.

### The population rules differ per endpoint, on purpose

`/v1/nfts/{id}` is the one endpoint that steps **outside** the browse
population: a removed or burned asset "remains a valid page with valid
history", so there is no `membership_status = 'member'` predicate — only
`collections.enabled`, applied inside the query. That is the address-keyed
equivalent of the slug-keyed `enabled_collection` guard, and it is what keeps
the `bench-*` fixtures invisible to detail, portfolio *and* search.

The portfolio steps outside it the other way: a burned asset has no owner
(`assets_burned_has_no_owner`), so it can never appear in one. `?collection=`
narrows only the grid — `collections` and `totalCount` ignore it — and an
unknown slug there yields an empty grid rather than a `404`, because unknown
*filter* input never becomes an error.

`heldSince` is nulled when the open ownership interval disagrees with the
observed `assets.owner` — the same predicate `integrity_owner_mismatch`
encodes. The card still reports the observed owner; it just refuses to date the
wrong wallet. Verified against a real drifted asset, not only a fixture.

### Cursors across five feeds

The ALG-625 codec was typed to `(collection_id, Sort)`, which a per-asset
timeline does not have. `fingerprint` now hashes an arbitrary list of scope
parts, so each feed binds its own: the asset address plus the `kind` set, the
collection id plus the `kind` set, the asset address alone, or the wallet plus
the `?collection=` filter. One deliberate divergence from the frozen examples:
the `-slot` and `wallet` cursors there carry no `f`, and we emit one anyway —
without it a `?kind=sale` cursor replayed on an unfiltered timeline would be
accepted and would silently skip rows, which is the exact failure the
contract's own rule exists to prevent. The cursor stays a conformant
`^[A-Za-z0-9_-]{8,512}$` and clients never decode one.

`RANK()`, not `DENSE_RANK()` — "ties share the lower rank and skip the next
values". `/holders` and a portfolio's `holderRank` share one windowed CTE, so
they cannot disagree about a wallet's position.

### Acceptance

**A 2021-era pig with 50+ events does not exist.** The criterion assumed
signature count ≈ event count; it is not close. Crawling the four busiest mints
a 400-mint scan could find (445, 440, 386 and 293 signatures) yielded 24, 21, 9
and 3 events — most signatures are listings, delistings and bids, not ownership
changes. A wider crawl of 400 `piggy-sol-gang` assets (9 611 signatures, 2 741
events) put the maximum at **30**, with 23 assets above 20 and none above 30.
So pagination is proven twice: against the deepest real pig
(30 events, 6 pages at `limit=5`, and at `limit=7`/`24` too — every page size
reproduces the ordered scan exactly, no duplicate, no gap, strictly descending
on `(slot, id)`), and against a synthetic 60-event asset in
`services/api/tests/detail.rs`, so the "50+" number is still actually exercised.

**The wallet endpoint matches DAS exactly** — for the three test wallets the
criterion asks for and then some:

| wallet | endpoint | DAS | |
|---|---|---|---|
| `CZk74oMn…` | 23 | 23 | match |
| `J7jnrbnM…` | 23 | 23 | match |
| `4pjqD8zV…` | 23 | 23 | match |
| `7iqZCone…` | 12 | 12 | match |
| `1BWutmTv…` | 433 | 433 | match, over 5 pages |

and, run over the whole tracked set, **0 of 17 820 assets disagree**.

(Agreeing with DAS turned out not to be agreeing with the chain. All 23 of
`J7jnrbnM…`'s are NFTs whose token was burned — mint supply 0 — which DAS still
attributes to that wallet. See [Burned is read from the mint](#burned-is-read-from-the-mint-pig-343).)

Two traps are worth recording, because both produce a convincing false
mismatch. First, **`searchAssets` by `ownerAddress` is not ground truth**: it
omitted 23 assets that `getAssetBatch` confirms the same wallet owns, and
returned three different totals for one wallet depending on the `burnt` /
`tokenType` filters (766, 826, 952). Per-asset `getAssetBatch` over the tracked
set is the authoritative comparison. Second, **DAS says "ownerless" two ways** —
the `burnt` flag, and an empty owner string on an asset it has not flagged yet —
while the schema stores both as `NULL`. Treating only the first as ownerless
reports every burned pig as drift (1 847 of them, which is exactly
`piggy-sol-gang`'s burned count).

### Conformance

The `check` job's Prism proxy now covers **every path in the document**, not
three. A registry-only database would leave the detail half serving empty pages
that validate nothing, so the job first inserts one synthetic asset and two
events (a mint and a priced sale) — every key copied from the contract's own
examples, so no on-chain address enters the repo outside `config/`. That
exercises `NftDetail`, `ActivitySummary` and both branches of `ActivityEvent`'s
kind-dependent nullability. Locally, all twelve proxied endpoints validate with
zero response violations.

Malformed-input checks go at the API **directly**, not through the proxy: Prism
validates the request first and answers its own `422`, so a bad `{id}`, an
over-large `limit` or an unknown `?kind=` never reaches the binary. The proxy
can only validate error bodies for well-formed requests that fail upstream,
which is why the `404` check stays on it and the `400`s do not.

`services/api/tests/detail.rs` covers what a schema check structurally cannot
see: page-size-invariant exhaustion, cursor rejection across all five feeds,
the `heldSince` disagreement rule, burned/removed/never-crawled assets, rank
ties, the four search interpretations, and that a disabled collection is
invisible to every one of them. `crates/data-model/tests/reads.rs` adds the
read-layer invariants: a keyset page is exactly a slice of the ordered scan at
every page size, the detail page shows traits `/facets` excludes, and a search
for `100%` is a literal.

## Rarity (ALG-627)

Statistical rarity per collection: a score, a `1..N` rank, `sort=rarity` on the grid,
and `rarityRank`/`rarityScore` on every response that carries an NFT card. The formula
lives in one migration and is implemented in one statement
(`crates/data-model/src/rarity.rs`).

```sh
indexer-admin rarity                      # recompute every enabled collection
indexer-admin rarity --expect-unchanged   # re-running writes nothing
indexer-admin rarity --verify             # ranks match an independent recomputation
indexer-admin rarity --explain <address>  # one asset's score, term by term
curl -s 'localhost:8080/v1/collections/piggy-gang/nfts?sort=rarity&limit=1' | jq '.data[0]'
```

### The formula

Population `P` is the browse population **verbatim** — `collection_id AND
membership_status = 'member'`, burned assets **in**, removed assets **out** — with
`N = |P|`. The trait set `T` is the collection's trait types with `is_facet`. For each
`t ∈ T` an asset has one value `v`, or the sentinel `⊥` when it carries none, and
`c(t, v)` counts the members of `P` with that cell.

> **score = Σ over t ∈ T of N / c(t, vₐ(t))**, summed in `numeric`, rounded to 6 dp
> **rank = row_number() OVER (ORDER BY score DESC, id)** — exactly `1..N`

Three choices, each forced by a measurement rather than a preference:

**Absence is a value, not a skipped term.** Every asset's score is then a sum over the
same `|T|` terms, so scores are comparable. Skipping would reward an asset merely for
having a slot filled. On Piggy Gang an `Earring` is worn by 258 of 747, so *wearing one
at all* is the rarity signal, and the 489 assets sharing `⊥` rightly contribute almost
nothing. The two treatments disagree on **723 of 747** ranks, by up to **280 places** —
this is not a cosmetic choice. `rarity --explain` shows it directly:

```
trait            value                   carriers           term
Body             Solana                         8      93.375000
Mouth            Golden Teeth                  12      62.250000
Head             Propeller Hat                 14      53.357143
Clothes          Solana Tee                    15      49.800000
Earring          Pink Diamond                  37      20.189189
Eyes             Focused                       56      13.339286
Background       Orange                       122       6.122951
Special          (absent)                     399       1.872180
                 SCORE                                300.305749
```

**Facetable trait types only.** `is_facet` is exactly the set `/facets` counts, so the
sidebar and the score can never disagree about which traits are real, and a
per-asset-unique `Name` stays out of the arithmetic. The cost is stated rather than
hidden: **Pig Mud has no facetable trait type at all** — its metadata host answers HTTP
530, so the only trait DAS ever cached is that unique `Name` — and all 2,073 of its
assets carry `rarityRank: null`. That is the honest answer; ranking them would mean one
2,073-way tie. `rarity` WARNs about it and points at the `metadata_uri_template` in
the cluster's registry (`config/mainnet-beta/collections.toml`) that fixes it with no
code change.

**Summed in `numeric`, stored as `double precision`.** `float8` addition is not
associative, and the same query returned three different digests under three planner
settings (parallel aggregate on and off, `hashagg` off). That would make
`--expect-unchanged` a coin flip and rewrite every row on every pass. `numeric` is exact
and order-independent by construction, at about 10% more time.

Ties are real but rare — 1 pair in 10,000 on Piggy SOL Gang — and broken by `id`, so the
rank is a deterministic `1..N` rather than a `RANK()` with gaps. (`/holders` does use
`RANK()`; that contract asks for shared ranks, this one asks for `1..N`.)

### Recompute

Every writer that can stale a rank flags its collection, **in the SQL layer** rather than
in each pipeline, so the flag is transactional with the write and no future caller can
forget it. `assets::upsert_batch` covers the live pipeline, the reconcile sweep and the
DAS backfill at once; `set_membership_and_flag` covers a Core asset leaving or rejoining;
`sync_trait_facets_and_flag` covers a `facet_exclude` edit — the one staleness source
that writes no asset row and would otherwise be invisible.

A **new Core mint does not arrive through the live pipeline**: `activity.asset_id` is a
foreign key and the decoder only resolves assets already tracked, so a brand-new Core
asset is discovered by the reconciliation sweep's `upsert_batch`. That is the same writer
that sets the flag, which is what makes the acceptance criterion structural rather than a
special case. The mint path also re-ranks inline, right after its transaction commits —
never inside it, which would hold every asset row of the collection inside the live
writer's transaction. A failure there is logged and dropped; the flag stands and the
drain is the backstop.

The drain is a third job in the ingester's existing scheduler. It runs every tick, needs
no Helius (so a Helius outage cannot freeze ranks), takes
`pg_try_advisory_xact_lock(627, collection_id)` and **skips rather than blocks** when a
second replica holds it during a rolling deploy. `RARITY_INTERVAL_SECS` (default 86400)
is only a backstop for a flag that was somehow missed — the flag is the trigger. Counters
go to `backfill_state` under `kind = 'rarity'`, with `progress.corrections` meaning the
same thing it does for reconciliation.

Measured on the real data: a full pass over all four collections is ~260 ms, and one Core
mint moves **577 of 747** ranks and all 747 scores.

### The browse sort, and why rarity cursors are fenced

`sort=rarity` is **rarest first** — it ascends the rank, which is the direction every
other sort takes — and `-rarity` is the same index scanned backwards. The keyset sorts on
the **rank, never the score**: `CursorKey.number` is an `i64` and the projection casts to
`bigint`, so a float score would be truncated into the cursor and the page would skip
rows. Unranked assets sort last through the same NULL-sentinel-inside-the-index trick
`number` uses (`coalesce(rarity_rank, 2147483647)`).

Because one pass moves most of a collection at once, a rarity cursor carries
`collections.rarity_version`, bumped only by a pass that actually changed rows. A re-rank
mid-scroll is then `400 invalid_cursor` — which the contract already calls a normal
recoverable condition — instead of silently skipping and repeating rows. The fence
applies to **rarity sorts only**, so a re-rank cannot invalidate a `number`, `name` or
`activity` cursor, and the three static collections never invalidate one at all. The same
version is part of the browse and detail cache keys, so a re-rank is visible on the next
request rather than after the 15 s TTL.

### Proof

Four layers, because "the ranks are right" is the whole issue:

1. a **hand-computed fixture** in `crates/data-model/tests/rarity.rs` whose scores are
   literals with the arithmetic written out — the only test that catches someone changing
   the formula and updating the oracle to match;
2. `rarity::verify`, an **independent recomputation** from different queries in exact
   `i128` fixed point, so agreement is evidence and not two copies of one rounding bug
   agreeing. Shipped as `rarity --verify`, so it runs against production and not only
   against fixtures;
3. **structural invariants** — `1..N` with no gap or duplicate, no pair out of order —
   plus `integrity.rarity_broken`, which every reconcile run snapshots, because a stale
   rank still serializes and still sorts;
4. the **triggers**: a mint, a membership move in both directions and a `facet_exclude`
   edit each flag the collection, and two concurrent passes do not collide.

On the real dataset all three implementations agree exactly: `rarity --verify` reports
0 score and 0 rank mismatches across 15,747 ranked assets, and a third deliberately naive
SQL recomputation agrees on Piggy Gang's 747. CI runs `rarity`, `rarity
--expect-unchanged` and `rarity --verify` on a three-asset fixture whose scores
(6.0 / 4.5 / 4.5) are hand-checkable, and the Prism proxy greps for a digit rather than
just a 200 — `null` is schema-valid for every rarity field, so `curl -sf` alone would
pass on an unimplemented feature.

**The frozen contract is untouched.** Both enum members and all three fields were
reserved in ALG-620, and `null` was always a valid value for them. Three prose strings
are now stale (the two `Reserved — always null…` descriptions, the `Sort` note about
`422`, and the `rarityNotReady` example); they are descriptions rather than schema —
nothing machine-checked reads them — so they belong in a doc-only follow-up under `/v1`'s
freeze rules. `Attribute.rarityPct` also stays `null`: the issue names score and rank,
and a value's own frequency is a separate change.

## Asset backup (PIG-217)

Not part of the indexer; it lives here because the mint list it is keyed by does. Piggy
SOL Gang's only working copy and all of Piggy Gang's art sat on two hosts nobody on the
team controls — an `r2.dev` development URL and a third-party S3 bucket.
`asset-backup/backup.py` copied every file once into a bucket the team owns, and
`asset-backup/manifests/` records what was copied: one `sha256sum`-format manifest per
set, plus `summary.json`.

### The run (2026-11-15)

| set | origin | files | size | absent |
|---|---|---|---|---|
| `piggy-sol-gang/json` | r2.dev `old/metadata/{mint}.json` | 10 000 | 12.0 MB | 0 |
| `piggy-sol-gang/images` | r2.dev `old/images/{mint}.png` | 10 000 | 1.872 GB | 0 |
| `piggy-gang/json` | r2.dev `metadata/{id}.json` | 9 921 | 13.8 MB | 0 |
| `piggy-gang/images` | S3 `piggysolgang`, `metadata/{id}.png` | 9 921 | 18.993 GB | 0 |
| `piggy-gang/json-s3` | S3 `piggysolgang`, `metadata/{id}.json` | 9 921 | 13.7 MB | 0 |
| | | **49 763** | **20.904 GB** | **0** |

`{mint}` is every mint in `config/mainnet-beta/seeds/piggy-sol-gang.mints.json`; `{id}` is every art
id in the migration app's mint map (`lib/mint-map.json` in `piggygang/migrate`, the old
`mint_map_prod.json`). Every PSG image is 1080×1080 and every Piggy Gang image
2800×2800; no two keys in a set share a file.

The copy is in the Railway project `Backups` (workspace PiggyGang), bucket
`piggy-assets-backup`, region `ams`, private:

```
backup/{set}/{key}.{ext}      the files, under the keys PIG-198 and PIG-199 will rehost them as
backup/_manifests/            the manifests and summary.json, byte for byte as committed here
backup/_journal/*.jsonl.gz    what the origin said about each key: ETag, Last-Modified, S3 version id
```

A project of its own, deliberately: the Indexer project is reconciled from
`.railway/railway.ts`, where omission is deletion, and a backup must not be one `apply`
away from that. There was no team Blob store to put it under `/backup/` in — PIG-184 has
not created one yet — so this is the issue's other option, a team bucket, at about
$0.30 a month.

### Why a line in a manifest can be believed

1. **Off the wire.** A file is kept only when its length equals the origin's
   `Content-Length` *and* its MD5 equals the origin's `ETag` — both hosts publish the MD5
   of a single-part object as its ETag, and the request says `Accept-Encoding: identity`
   so the bytes on the wire are the stored bytes. `http.client` returns a short body
   without complaint, so the length is compared by hand. All 49 763 passed on the first
   attempt.
2. **From disk.** `manifest` re-hashes every file and refuses to write a line that
   disagrees with what was hashed off the wire. It also walks every PNG — each chunk's
   CRC, `IEND` as the last byte, the pixel stream inflating to exactly the size the
   header implies — because an ETag match proves the copy equals the origin's object, not
   that the object is a whole image: an upload cut short at the origin has a perfectly
   good ETag. And it parses every document and looks up each URL it names in the backup,
   recording any that is not there. One kind is not: each of the 9 921 original S3
   documents also names an old image on shdw-drive, which answers 404. Those files are
   not in the backup and cannot be recovered from it.
3. **In the bucket.** Every put carries a `Content-MD5` the bucket enforces, and then
   every file is read back and hashed: 49 763 of 49 763 identical, 20.904 GB in 208 s.

```bash
python3 -I asset-backup/backup.py verify --root <dir>      # a copy on disk: same files, same bytes, nothing extra
(cd <dir> && sha256sum -c --quiet <repo>/asset-backup/manifests/*.sha256)       # hashes only, with coreutils alone: extra files go unnoticed
python3 -I asset-backup/backup.py upload --check-only --credentials <file>     # the bucket: reads back every file the manifests list
```

`upload` is the one command that needs more than the standard library: `boto3`,
installed where `-I` can find it. That is the distribution's `python3-boto3`, or a
virtual environment (`python3 -m venv <venv> && <venv>/bin/pip install boto3`) whose
`<venv>/bin/python3` then runs the command. A bare `pip install boto3` can land in the
user site, which `-I` leaves out. The read-back covers the files the manifests list; the
copies of the manifests and journals under `backup/_manifests/` and `backup/_journal/`
are skipped, not checked.

`<file>` is the output of `railway bucket credentials --bucket piggy-assets-backup --json`,
run from a directory linked to the `Backups` project; it prints the secret key, so
redirect it rather than read it. Bucket egress is free, which is what makes a full
read-back the routine check rather than a sample. `download` is resumable — the journal
records a verdict per key, so a re-run asks only for what is missing — and `-I` keeps
Python from importing anything out of the working directory, which matters for a tool
whose job is to write other people's files to disk.

### What the run taught us

- **The issue listed four sets; there are five.** The S3 bucket holds the original
  October 2024 Piggy Gang documents beside the images, and the Core collection
  account's own on-chain URI points at one of them
  (`metadata/03dd82c0e9889c567422.json`). They spell attributes `traitType`/`traitVal`
  instead of `trait_type`/`value` and name each pig's old image on shdw-drive, which now
  answers 404. The r2.dev documents every live asset uses are the corrected copies:
  across all 9 921 pairs every other field is identical. Worth knowing before PIG-209
  rewrites the collection URI.
- **"Every file" means every file a key is known for.** Neither host can be listed — S3
  answers 403 to a list request and r2.dev 404 — so the claim is checked from the other
  side: every on-chain URI, source URI and image of all 747 Core assets, and the image of
  all 10 000 PSG, resolves to a file in the backup. r2.dev does serve zero-byte folder
  markers, and the only ones found are `old/`, `old/images/`, `old/metadata/` and
  `metadata/`; 29 other plausible names answer 404. A key that does not exist on S3 also
  answers **403, not 404**, which is why the journal keeps `denied` apart from `missing`
  and retries it on the next run.
- **The mint map and the hosted documents agree.** All 9 921 r2.dev Piggy Gang documents
  name, as the image they replace, exactly the mint the migration app's map pairs with
  that art id: two independent records of one pairing, zero disagreements.
- **r2.dev took 10 requests a second without one 429** — 29 921 requests in 50 minutes.
  The throttle spaces requests evenly with no burst, halves its rate on a 429 or 5xx,
  and was never asked to.
- **The bucket checks `Content-MD5` and nothing newer.** A put with a wrong
  `x-amz-checksum-sha256` is stored without complaint, so the SDK's newer checksum
  headers are switched off rather than trusted, and the read-back is the check that
  counts.

Not covered, on purpose: Piggy Girl Gang, which already sits on Vercel Blob (whose
account that store is in is PIG-184's question, not this one's), and the 79 PSG mints the
map leaves out, which have no art id to fetch (PIG-183).

## Authority check (PIG-182)

Not part of the indexer either; it lives here because the registry and the mint lists it
checks do. Every metadata update the migration plan makes needs one signature, and whose
it is was an assumption: the registry *states* an `update_authority` for each Token
Metadata collection, and nothing had ever compared that with the chain.
`authority-check/authority.py` does, for every enabled collection in a cluster's
registry, and `authority-check/reports/<cluster>.json` records what it read.

### The run (2026-11-28, mainnet-beta)

| collection | standard | listed | live | burned | update authority of the live ones | `isMutable` | exceptions |
|---|---|---|---|---|---|---|---|
| `piggy-sol-gang` | Token Metadata | 10 000 | 7 841 | 2 159 | `7Nsng…ejCV` on all 7 841 | all | 0 |
| `piggy-girl-gang` | Token Metadata | 5 000 | 4 416 | 584 | `7Nsng…ejCV` on all 4 416 | all | 0 |
| `pig-mud` | Token Metadata | 2 073 | 1 995 | 78 | `7Nsng…ejCV` on all 1 995 | all | 0 |
| `piggy-gang` | Core | 747 minted | 745 | 2 | root `7Nsng…ejCV`; every asset defers to the collection | no `ImmutableMetadata` anywhere | 0 |

One key signs for all four: `7NsngNMtXJNdHgeK4znQDZ5xVzT2nkGoGRGhMWApejCV`, the
`update_authority` the registry already named for the three Token Metadata collections —
and, which the registry has no field for, the root update authority of the Piggy Gang
Core collection. That collection account carries one plugin, Royalties (5%, one
recipient, no rule set, managed by the update authority), and **no `UpdateDelegate`**;
its URI is the S3 document the backup section above describes. None of the 745 assets
has a plugin of its own, so nothing sits between the root authority and any of them.

### Asked from both sides

The per-mint read starts from the registry, so on its own it can only confirm what the
registry already lists. The check therefore asks the Token Metadata program the opposite
question as well: every metadata account, anywhere, whose update authority is that key.
It returns 15 174 — exactly the 14 252 live mints above plus the 922 burned ones whose
metadata account was left open, and the same accounts, not just the same number. The key
controls nothing outside the three mint lists, and no listed mint answers to anyone else.
The same query for delegate records (Token Metadata lets an update authority hand a mint
to a second signer) returns none.

### Why a row can be believed

1. **The accounts, not an index of them.** Every figure comes from
   `getMultipleAccounts` and filtered `getProgramAccounts` at `finalized`, never from
   DAS: DAS is an index of these accounts that trails them, and the indexer built on it
   is wrong about which mints are live (below). An NFT's mint and metadata accounts
   travel in the same call, so both are seen at one slot, and every call carries
   the newest slot any earlier call saw as `minContextSlot`, so the run never steps back
   in time and a lagging node cannot answer from before something already found. It also means no API key — the public RPC serves every call the check
   makes: 17 073 mints in about 350 requests, three to eight minutes depending on the day.
2. **Nothing is trusted for where it was found.** A metadata account has to be owned by
   the Token Metadata program and name the mint it was derived from; a mint account has
   to be owned by the token program; the collection by the Core program the registry
   names; and the endpoint has to state the cluster's genesis hash first, because on the
   wrong chain every mint is merely missing, which would read as "all burned". The
   metadata address derivation is thirty lines of Python, pinned in the tests to
   addresses `solana find-program-derived-address` produced.
3. **Decoded the way the programs decode.** A metadata account is read as Token
   Metadata's own lenient deserializer reads it — an account the program cannot
   deserialize is one nobody can update, so that is an exception rather than a guess —
   and the Core layouts are the declarations in `mpl-core`'s source, in their order. The
   tests build every account from synthetic keys and run in CI.
4. **Counted twice, from opposite ends.** For Token Metadata that is the section above.
   For Core, the 745 assets found by filtering on their update authority equal the
   `current_size` the collection account keeps for itself.

### Running it

```bash
python3 -I authority-check/authority.py check --cluster mainnet-beta --rpc https://api.mainnet-beta.solana.com
python3 -I authority-check/authority.py check --cluster mainnet-beta --rpc <endpoint> --expect-unchanged   # before every mainnet update
python3 -I authority-check/authority.py check --cluster mainnet-beta --rpc <endpoint> --write              # after a deliberate change: record it
python3 -I -m unittest discover -s authority-check                                                         # its tests; no network
```

The first form exits 1 on any exception: a live mint under another key, an immutable one,
an account that is not what its address promises, a delegate of any kind — a Token
Metadata delegate record still in force, or an `UpdateDelegate` plugin that lets somebody
but the update authority sign — and a Core adapter (an Oracle, a lifecycle hook) that is
consulted on updates. `--expect-unchanged` asks
the question a release gate actually has — *has who-can-sign moved since the table was
written* — and compares with the committed report instead: the authorities, every
exception, the Core collection's root authority, plugins, adapters and URI, an asset's
own adapters, and anything the key controls beyond the mint lists. Counts are deliberately not part of that comparison.
Pigs are burned and swapped every week, which changes how many there are and not who
holds the pen; the counts that moved are printed and nothing more. So the day the app's
key becomes an update delegate (PIG-226), or the authorities move (PIG-216), the gate
fails until the new state is recorded with `--write` and committed — which is the point.
The two flags cannot be combined: a run that replaced the report it was comparing against
would fail once and pass the next time.

`--rpc` takes the bare endpoint, by the rules `indexer-config` applies: https, no query
string, no credentials, and only its origin is ever printed. A provider that wants a key
gets it from the environment — `--rpc https://mainnet.helius-rpc.com --api-key-env
HELIUS_API_KEY --rps 10` — never from the command line, and only over https. Exit status 2 means the check
could not be made (wrong chain, unreachable endpoint, a registry it will not guess its
way around), which is never to be read as a pass. Standard library only and Python 3.9,
because that is what macOS ships: the registry is read by a strict reader for the part of
TOML these files are written in, which refuses anything else by line number, and which
the tests hold to `tomllib` on a Python that has one.

Program ids come from `config/programs.toml` and the expected authorities from the
registry; the script holds no address of its own. It does repeat the two genesis hashes
from `crates/config`, for the reason they are allowed there.

### What the run taught us

- **"Live" is the mint's supply, and the indexer does not have it.** 685 NFTs the API
  serves as live, each with an owner, have a supply of zero: 260 Piggy SOL Gang, 381 Piggy
  Girl Gang and 44 Pig Mud. All but one still have their metadata account, so the token
  went in a plain SPL `burn` rather than through Token Metadata. For 431 of them the API
  still names one old marketplace escrow as the owner, and every one of the 26 looked at
  was pulled out of that escrow and burned on 2026-09-12; others went through
  wallet-cleanup tools as recently as 2026-11-19 and 2026-11-20. The indexer has no
  activity row for those transactions, still shows the owner from before the burn, and
  the hourly reconciliation, which takes a burn from DAS's `burnt` flag and nothing
  else, has not corrected it in eleven weeks. Of the 922 burns that left the metadata
  account open it knows 238; of the 1 899 that closed it, all but one. Every mint the
  indexer calls burned *is* burned, so the disagreement runs one way only. The live
  counts above are therefore lower than `stats.supply`, and a mint list for a mainnet
  update should be built from the mint account's supply, not from the API. This is the
  indexer as it was on the day of the run; PIG-343 made the sweep read the supply itself
  ([Burned is read from the mint](#burned-is-read-from-the-mint-pig-343)).
- **A burned mint's metadata can still be written.** All 922 leftover metadata accounts
  are mutable and under the same key. An update run that includes them wastes a fee per
  mint and breaks nothing.
- **There is no `UpdateDelegate` plugin to add a delegate to.** The plan for the app's
  key (PIG-226) says "add it as an additional delegate on the collection's UpdateDelegate
  plugin". The plugin does not exist yet, so the first transaction creates it.
- **Two comments in the mainnet registry describe an older chain.** Every live Piggy
  Girl Gang URI already points at the Vercel Blob copy, not at shdw-drive (the update
  authority rewrote them on 2026-08-29, in some 5 000 `UpdateMetadataAccountV2`
  transactions); and Pig Mud's URIs name shdw-drive for 1 982 mints and fleek for only
  13. Piggy SOL Gang is further along than its entry says as well: 7 825 of the 7 841
  live URIs already are the r2.dev path the `metadata_uri_template` spells out, and the
  other 16 still name shdw-drive. The templates still do their job, so the registry is
  left alone here; the comments belong to the stories that remove the templates
  (PIG-206, PIG-207, PIG-208).
- **Nothing is in a certified collection, and the token standard is uneven.** The
  `collection` field is unset on all 14 252 live mints. `token_standard` is unset on
  every Piggy Girl Gang and on those 16 Piggy SOL Gang — accounts no instruction that
  sets it has ever rewritten — and `NonFungible` everywhere else. Worth having both
  shapes among the PIG-204 rehearsal fixtures.
- **A free RPC tier can refuse the batch size.** One public provider caps
  `getMultipleAccounts` at ten keys and answers 403 with the reason in the body, so the
  check repeats what a refusing endpoint says instead of reporting a bare status.

Not covered, on purpose: proving that the team *holds* the key. That is a signature, not
a read, and it is recorded in the issue.

## Roadmap

- ALG-619 — data model & collections registry (migrations, `ingest_state`) — done
- ALG-620 — freeze v1 API contract (OpenAPI) + mock server for Explorer — done
- ALG-621 — DAS backfill (assets, attributes, owners) — done
- ALG-622 — historical activity backfill (archival API) — done
- ALG-623 — live pipeline: `ws` adapter (Enhanced WebSockets), ingester service — done
- ALG-624 — reconciliation: periodic DAS diff + self-heal — done
- ALG-625 — public REST API: browse, facets, search — done
- ALG-626 — public REST API: detail, activity, portfolio — done (`/v1` complete)
- ALG-627 — rarity scoring & ranks — done
- ALG-628 — prod monitoring/alerting · ALG-629 — external collections
- PIG-113 — cluster-aware config: `SOLANA_CLUSTER`, explicit endpoints, cluster on `/health` — done
- PIG-134 — per-cluster registry (`config/<cluster>/`) + raffles program config — done; the devnet registry holds placeholders until the fixture addresses land
- PIG-116 — the `devnet` Railway environment: its own Postgres, `api`, `ingester`, `admin`, `api.devnet.indexer.piggygang.net`, deploying `main` — done
- PIG-139 — seed + backfill the devnet registry, register its webhook, verify live tracking
- PIG-343 — burns read from the mint's supply in the hourly sweep, a move and a burn in one transaction decoded, version-1 transactions fetched — done
- PIG-187 — history coverage measured (`indexer-admin coverage`), an NFT that changes hands with its token account decoded, Alpha Art and Magic Eden's collection offers named — done; the `--reclassify` crawls that apply it to stored history run after the deploy ([Coverage](#coverage-pig-187))
