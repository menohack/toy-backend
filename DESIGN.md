# Toy Game Backend — Design (North Star)

Status: draft v0.3 · Owner: James · Living doc, update as decisions change.

## Goal

Build the *shape* of a real online-game backend: many small C++ services that talk through Kafka.
Each service owns its own datastore: Postgres, MongoDB or Redis, chosen to fit the service (see
[Storage](#storage)). Every service runs as N instances under Docker Compose in WSL.
**What we want to learn:** how the services fit together, how messages flow, how it scales and how it fails.
**What we skip:** game logic, real auth crypto, a polished API, anti-cheat, and production ops.

**Why:** this is prep for the QGS interview with Mark James (VP of Technology). The system design
question will likely cover multiplayer sessions, matchmaking, player data and persistence, live ops,
telemetry, cost and scaling, and release pipelines. I should be able to sketch it in about 20 minutes
and explain how I would staff it. Mark advises AccelByte, so expect him to ask which pieces to build
and which to buy. See [Interview map](#interview-map).

## Ground rules

1. **Each service owns its own datastore.** No service reads another service's store. To use another
   service's data, read its events or keep a local copy (a projection) built from them.
   All instances of a service share that service's store.
2. **Services talk only through Kafka.** There are two exceptions, both at the edge:
   client↔gateway (HTTP + JSON) and client↔gameserver (UDP gameplay). The gameserver itself reaches
   the services through Kafka, which runs over TCP.
3. **There is no server push. Clients poll.** A long-running action, such as queueing or buying,
   returns `202 Accepted` with an id, and the client polls `GET` on that id until it is done.
4. **Delivery is at-least-once, so handling is idempotent.** A service that produces facts uses a
   *transactional outbox*: the state change and the outbox record are written together, then a relay
   publishes the record to Kafka. Consumers dedupe on `event_id` (an *inbox*) in the same atomic write
   as their own change, so a repeated message is skipped. Each store does this its own way; see
   [Storage](#storage).
5. **Partition key = the entity whose ordering matters** (usually `player_id`, `match_id` or `queue_id`).
   Instances of one service share a consumer group, so Kafka spreads partitions across them.
6. **Every service can scale horizontally** (`docker compose up --scale <svc>=N`). A service that can't
   must say why in this doc.

## Services

| Service | Responsibility | Store: owns | Consumes | Produces |
|---|---|---|---|---|
| **gateway** | Client entry point over HTTP + JSON. Checks tokens, publishes each call as a Kafka request, and holds the HTTP request open until the reply arrives or a timeout returns `504`. | — (stateless) | `gateway.inbound` | `*.requests` |
| **account** | Signup and login; issues signed tokens. | **Postgres:** accounts, credentials | `account.requests` | `account.created`, replies |
| **profile** | Player profile, level/XP, MMR. | **MongoDB:** one document per player | `profile.requests`, `account.created`, `match.completed` | `profile.updated`, replies |
| **inventory** | Wallet (soft currency) and items, with an append-only ledger. | **Postgres:** wallets, items, ledger | `inventory.commands`, `account.created`, `match.completed` | `inventory.changed` |
| **store** | Catalog and purchase orders. | **Postgres:** catalog, orders | `store.requests`, `inventory.changed` | `inventory.commands`, `store.order.completed` |
| **matchmaking** | Holds the ticket queue and groups players into matches by MMR. | **Redis:** ticket pool (a ZSET per queue, scored by MMR, tickets expire by TTL), MMR projection (a hash) | `matchmaking.requests`, `profile.updated`, `match.allocated` | `match.formed`, replies (ticket status, with the server address once allocated) |
| **director** | Match lifecycle: assigns a game server to each match, issues a join token per player, and tracks server health. | **Redis:** a heartbeat key per server with a TTL (expired key = dead server), active matches (hashes) | `match.formed`, `gameserver.heartbeat`, `match.completed` | `match.allocated` |
| **gameserver** | Fake simulation. Clients connect over UDP and present a join token, the server "plays" the match for a few seconds, then reports the result. | — (in-memory) | `match.allocated` | `gameserver.heartbeat` (includes its UDP address), `match.completed` |
| **leaderboard** | Ranked views of players. | **Redis:** a ZSET per board | `profile.updated`, `leaderboard.requests` | replies |
| **liveops** | Remote config, feature flags and timed events (for example a double-XP weekend, a store sale, closing a queue). | **MongoDB:** config and event documents | `liveops.requests` (admin) | `liveops.config` (compacted) |
| **telemetry** | Reads every topic and rolls the events up into KPIs: CCU, matches per minute, queue time p50/p95, revenue. MongoDB stands in for a data warehouse. | **MongoDB:** time-series collection of raw events, KPI rollups | `*` (regex subscription, its own consumer group) | — |
| **botclient** *(tool)* | Load generator: simulated players that sign up, queue, play and buy. | — | — (HTTP to gateway, UDP to gameserver) | — |

`liveops.config` is a compacted topic. Profile (XP multiplier), store (prices) and matchmaking (which
queues are open) each read it from the beginning on startup and keep the latest values in memory.

Later, if time allows: `social` (friends/party), `presence`, and a push channel (long-poll, SSE or
WebSocket, plus a `notifier` service) if polling load becomes the bottleneck.

## Storage

Each service gets the store that fits it. Postgres holds money and identity, which need ACID
guarantees. MongoDB holds documents whose shape keeps changing. Redis holds short-lived state and
ranked projections. *(I already know MySQL and Postgres, so MongoDB and Redis are here partly for the
exposure.)*

| Store | Services | Why |
|---|---|---|
| Postgres | account, inventory, store | Unique constraints, multi-row ACID transactions, an auditable ledger |
| MongoDB | profile, liveops, telemetry | One document per player or config, flexible schema, time-series collections |
| Redis | matchmaking, director, leaderboard | Sorted sets, TTLs and speed; the state is short-lived or can be rebuilt |

**How the outbox and inbox work in each store:**
- **Postgres:** `outbox` and `inbox` tables are written in the same transaction as the change. The
  relay polls with `FOR UPDATE SKIP LOCKED`, so several instances can relay safely.
- **MongoDB:** `outbox` and `inbox` collections are written in a multi-document transaction. That
  needs a replica set, so Mongo runs as a single-node replica set in Compose. The relay tails the
  outbox with a *change stream* instead of polling.
- **Redis:** one Lua script atomically updates the state, adds the `event_id` to an inbox set, and
  `XADD`s the event to an outbox stream. The relay reads the stream as a consumer group
  (`XREADGROUP`) and `XACK`s once Kafka confirms the publish.

**Redis must be rebuildable.** With AOF and `appendfsync everysec`, Redis can lose about a second of
writes. Every Redis-backed service must therefore recover from Kafka:
- **leaderboard and the MMR projection:** replay `profile.updated` from offset 0. That topic is
  compacted by `player_id`.
- **matchmaking:** lost tickets are dropped, and those players queue again.
- **director:** rebuilds active matches from the `match.*` topics. It waits one heartbeat interval
  before declaring any server dead.

## Graph

Edges show logical flow. Every arrow between services is a Kafka topic, never a direct call. Node
colours show each service's store: blue is Postgres, green is MongoDB, red is Redis.

```mermaid
flowchart LR
    client([Client / botclient])
    gw[gateway]

    subgraph core[Services]
        acc[account<br/>Postgres]
        prof[profile<br/>MongoDB]
        inv[inventory<br/>Postgres]
        store[store<br/>Postgres]
        mm[matchmaking<br/>Redis]
        dir[director<br/>Redis]
        gs[gameserver xN]
        lb[leaderboard<br/>Redis]
        lo[liveops<br/>MongoDB]
    end

    tel[(telemetry<br/>MongoDB<br/>taps every topic)]

    classDef pg fill:#dbe9f6,stroke:#336791,color:#000
    classDef mongo fill:#dff0d8,stroke:#13aa52,color:#000
    classDef redis fill:#f8d7da,stroke:#d82c20,color:#000
    class acc,inv,store pg
    class prof,lo,tel mongo
    class mm,dir,lb redis

    lbx[HAProxy]
    client -- HTTP + JSON --> lbx --> gw
    client <-.->|UDP gameplay| gs

    gw -- account.requests --> acc
    gw -- profile.requests --> prof
    gw -- store.requests --> store
    gw -- matchmaking.requests --> mm
    gw -- leaderboard.requests --> lb

    acc -- account.created --> prof
    acc -- account.created --> inv

    mm -- match.formed --> dir
    dir -- match.allocated --> gs
    dir -- match.allocated --> mm
    gs -- gameserver.heartbeat --> dir
    gs -- match.completed --> dir
    gs -- match.completed --> prof
    gs -- match.completed --> inv

    prof -- profile.updated --> mm
    prof -- profile.updated --> lb

    store -- inventory.commands --> inv
    inv -- inventory.changed --> store

    lo -- liveops.config --> prof
    lo -- liveops.config --> store
    lo -- liveops.config --> mm

    acc & prof & store & mm & dir & lb & inv -.->|"gateway.inbound (replies)"| gw
    core -.-> tel
```

## Messaging conventions

- **Topic names:** `<domain>.<noun|event>`. There are three kinds:
  - `*.requests`: gateway → service, needs a reply.
  - `*.commands`: service → service, asks for a change.
  - Events in past tense (`match.completed`): facts that any number of consumers can subscribe to.
- **JSON everywhere except gameplay.** HTTP bodies are JSON. Each Kafka message has the partition key
  as a UTF-8 string for its key and a JSON envelope for its value:
  `{ event_id, type, version, occurred_at, key, correlation_id, causation_id, reply_to?, payload }`.
  Only client↔gameserver UDP uses its own small packet format.
- **Request/reply over Kafka:** the gateway publishes the request with
  `reply_to = <gateway instance id>` and holds the HTTP request open, up to 5s before returning `504`.
  The service replies on `gateway.inbound` with `causation_id = <request event_id>` (the gateway
  matches on this) and key = `reply_to`. The payload is `{status, body}`, which the gateway turns
  straight into the HTTP response.
  - **Every gateway reads every reply.** Each gateway instance reads every partition of
    `gateway.inbound` under its own consumer group, starting from `latest`, and drops replies that
    aren't for it. *Simple, but it's the first scaling limit to discuss* (see the open questions).
  - **Readiness:** a gateway reports healthy only once its reply partitions are assigned. Otherwise
    `latest` would skip replies sent in that gap, and their requests would time out.
- **When a publish goes through the outbox:** only when it must be atomic with a state change. A
  signup writes the account, `account.created` and its reply in one transaction. Read-only replies
  (login, get) are produced directly. The gateway has no state, so it produces its requests
  directly.
- **Async actions:** a request that starts long-running work, such as joining a queue or placing an
  order, gets an immediate reply carrying an id, and the gateway returns `202`. Each poll after that is
  an ordinary request/reply.
- **Partitions:** 6 per topic to start. That's more than we expect to run per service, so scaling up
  has room.
- **Retention:** `gateway.inbound` and `account.requests` keep messages for 1 hour. A reply is
  useless once its request has timed out, and signup/login requests carry passwords, so they
  shouldn't sit on disk. *(Production would carry credentials over a direct TLS call to auth, not
  through a log.)*
- **Auth:** account signs JWTs with HS256 and a 24h expiry, and the gateway verifies them locally on
  every request. Services trust the `player_id` the gateway puts in a request. *(Production: an
  asymmetric algorithm so the gateway holds only a public key, short-lived tokens with refresh, and a
  revocation list.)*

## Key flows

1. **Signup/login.** The client sends `POST /login` to the gateway, which publishes to
   `account.requests`. Account replies with a token on `gateway.inbound`. Later requests are checked at
   the gateway without another trip to account. Account also publishes `account.created`, and in
   response profile creates a profile and inventory grants a starter wallet.
2. **Match loop (the core one).**
   1. The client sends `POST /matchmaking/tickets`. The gateway publishes it to
      `matchmaking.requests`, keyed by `queue_id` so that one instance owns each queue. The client
      gets back `202 {ticket_id}`.
   2. The client polls `GET /matchmaking/tickets/{id}`.
   3. Matchmaking publishes `match.formed`. Director picks a gameserver that has a recent heartbeat
      and publishes `match.allocated{server_addr, join_tokens}`, keyed by `server_id`.
   4. Matchmaking also consumes `match.allocated` and stores the address and the player's token on
      the ticket. The client's next poll returns `ready` with both.
   5. The client connects to the gameserver over UDP and presents its token. The gameserver checks
      it against the `match.allocated` it received, plays the match, and publishes `match.completed`.
   6. Profile updates XP and MMR and publishes `profile.updated`, which feeds leaderboard and
      matchmaking's MMR projection. Inventory grants rewards, and director closes the match.
   7. The client polls profile and inventory to see the results.
3. **Purchase.** The client sends `POST /store/orders` and gets back `202 {order_id}`. Store creates
   the order as PENDING and sends `inventory.commands{debit+grant, order_id}`. Inventory applies it in
   one transaction, idempotent on `order_id`, and publishes
   `inventory.changed{order_id, ok|insufficient_funds}`. Store marks the order COMPLETE or FAILED. The
   client polls `GET /store/orders/{id}`. *A saga in miniature.*
4. **Failure: a gameserver dies.** The clients' UDP traffic stops. Director notices the missing
   heartbeats and publishes `match.aborted` *(TBD)*, which re-queues the players or refunds them.

## Tech stack

- C++20 and CMake, built inside Docker with no vcpkg. Ubuntu 24.04 packages provide most
  libraries; mongo-cxx-driver and redis-plus-plus are built from source in a cached `deps` stage.
  There's one root `Dockerfile`, and `--build-arg SERVICE=<name>` picks which service it builds.
- Kafka client: librdkafka through its plain C++ API, wrapped in `libs/common/kafka`.
- Stores: libpqxx (Postgres), mongo-cxx-driver (MongoDB), redis-plus-plus (Redis, built on hiredis).
- JSON: nlohmann/json. Auth: OpenSSL (HMAC for JWTs, PBKDF2 for passwords), in `libs/auth`.
- HTTP at the gateway: cpp-httplib. Each in-flight request holds one worker thread (64 per instance)
  while it waits for its Kafka reply: simple, but it caps concurrency. Boost.Beast with async waits
  would remove the cap.
- Load balancer: HAProxy in front of the gateways. It finds the replicas through Docker DNS and
  health-checks `/healthz`.
- UDP at the gameserver: Boost.Asio.
- Infra: one Kafka broker in KRaft mode and one store container per service. MongoDB runs as a
  single-node replica set and Redis with AOF on. All of it runs in Docker Compose on WSL2, optionally
  with Redpanda Console to look at topics.
- Gameserver ports: scaled gameservers can't all bind the same host port. So each advertises its
  container address in its heartbeat, and botclient runs inside the Compose network to reach them. In
  production, a fleet manager (Agones, or AccelByte's equivalent) would assign public ports.

## Running (from WSL, repo root)

```
docker compose up -d --build                                  # the game backend, on :8000
docker compose up -d --scale gateway=3 --scale account=2      # more instances
docker compose logs -f account                                # a service's logs
sh scripts/m1-check.sh                                        # signup/login/me + burst, via the LB
docker compose --profile echo up -d --build                   # M0 echo services (off by default)
sh scripts/m0-check.sh                                        # outbox→Kafka→inbox, exactly once
docker compose --profile tools up -d console                  # topic browser on :8080
docker compose --profile echo down -v                         # stop everything and wipe all data
```

## Repo layout

```
DESIGN.md
docker-compose.yml
libs/common/        # kafka wrapper, envelope, topics, config, logging
libs/auth/          # JWT (HS256) tokens, PBKDF2 password hashing
libs/store-pg/      # pg wrapper + outbox relay (polling) + inbox
libs/store-mongo/   # mongo wrapper + outbox relay (change stream) + inbox
libs/store-redis/   # redis wrapper + Lua outbox/inbox + stream relay
services/<name>/    # one dir per service: src/, CMakeLists.txt (the root Dockerfile builds it)
infra/kafka/        # create-topics.sh: every topic, its partitions and config
infra/haproxy/      # load balancer config for the gateway replicas
scripts/            # checks and chaos helpers
tools/botclient/
```

## Milestones

- **M0 Skeleton ✅** Compose with Kafka, `libs/common`, and an echo service that proves the
  outbox→Kafka→inbox path. Run it once against each store (Postgres, MongoDB and Redis), so all three
  adapters are proven before any real service is built.
  - *How:* `services/echo` runs as `echo-pg`, `echo-mongo` and `echo-redis`. Each one pings through
    its own outbox and consumes every store's pings through its inbox. `scripts/m0-check.sh` pauses
    the pings and checks that each store received every ping exactly once.
  - *Result:* 7 instances (pg×3, mongo×2, redis×2) went through 9 `kill -9`/restart cycles under
    load. Every store still received every ping exactly once, and the inboxes skipped 381
    redeliveries.
  - *Learned:* `docker kill` doesn't trigger a restart policy, so simulate a crash with kill then
    `docker start`. Rebalances cause commit failures ("generation id is not valid"), and the
    redeliveries that follow are what the inbox exists for.
- **M1 Login ✅** gateway + account; request/reply over Kafka.
  - *How:* clients reach HAProxy on `:8000`, which spreads requests across the gateways. Account
    (Postgres) handles `account.signup`, `account.login` and `account.get`. `scripts/m1-check.sh`
    covers the happy paths, the error paths (409, 400, 401, a tampered token), a burst of 200
    signups and 200 logins, and one `account.created` per signup.
  - *Result:* with gateway×3 and account×2, every check passed and the load balancer split requests
    evenly (773/773/765). Login latency was about 90ms p50 and 240ms p95 at 25 concurrent clients.
    Most of that is queueing behind the PBKDF2 hash, which each account instance computes one login
    at a time.
  - *Learned:*
    - **A timeout isn't a failure.** I killed an account instance in the middle of 300 signups. 65
      clients got `504`, yet all 300 accounts were eventually created, each with exactly one
      `account.created`. A client that retries a 504'd signup gets `409`.
    - **A hard-killed consumer stalls its partitions** until the session times out: about 50s with
      Kafka's 45s default. Lowering it to 10s cut that to 20 `504`s out of 1,500 signups.
    - **Right after a deploy, latency spikes** (p95 around 5.8s) while the consumer groups settle.
    - **Parallel `docker compose build`s corrupted the shared build cache.** It's now locked.
- **M2 Match loop:** matchmaking → director → gameserver → `match.completed`.
- **M3 Consumers:** profile, inventory, leaderboard and telemetry, all reacting to events.
- **M4 Economy and live ops:** the store purchase saga, plus liveops config (e.g. a double-XP event).
- **M5 Break it:** run with `--scale`, kill instances mid-flow, watch consumer rebalances, replay topics,
  and measure end-to-end latency with botclient.
- **M6 Talk track:** redraw the whole design from memory in 20 minutes, including staffing and
  build-vs-buy.

## Release pipeline (toy version)

- CI builds one image per service, tagged with the git SHA. Compose pins the tags.
- Each service owns its migrations and runs them on startup. Schema changes are expand → migrate →
  contract only, so old and new instances can run side by side.
- Event schemas only change in additive, backward-compatible ways. A breaking change gets a new
  `version` and both versions are consumed until the old producers are gone.
- A rolling deploy replaces one instance at a time. Kafka rebalances its partitions to the remaining
  instances, which is the thing to watch during M5.

## Interview map

| Topic Mark may raise | Where it lives here | Build or buy (e.g. AccelByte) |
|---|---|---|
| Multiplayer sessions | director + gameserver; clients play over UDP and join with a token; heartbeats; `match.aborted` | Buy dedicated-server fleet management early; build director logic only if it's a differentiator |
| Matchmaking | matchmaking, one owner per queue partition, MMR projection | Buy first, build once custom rules matter |
| Player data / persistence | One store per service: Postgres for money and identity, MongoDB for player documents, Redis for short-lived state that can be rebuilt; outbox/inbox; projections | Buy IAM and cloud save; build the game-specific data |
| Live ops | liveops + compacted `liveops.config` | Build; it's cheap and tied to the game design |
| Telemetry | telemetry tap → KPIs | Pipe events to a warehouse; build dashboards only |
| Cost and scaling | `--scale`, partitions as the ceiling, stateless gateway | — |
| Release pipeline | Section above | Buy CI; build the deploy scripts |

**Staffing talk track (team of about 3 backend engineers):**
1. Platform: gateway, account, `libs/common`, infra/CI, telemetry.
2. Online gameplay: matchmaking, director, gameserver integration.
3. Economy and live ops: profile, inventory, store, liveops.

The first hire beyond that is an SRE/devops engineer, once there are real players.

## Open questions

- Client retries after a timeout: should we take an `Idempotency-Key` header, use it as the request's
  `event_id`, and store each reply so a retry gets the original answer instead of a `409`?
- Faster restarts: static group membership (`group.instance.id`) would let a restarted instance
  take its partitions back without a rebalance. That needs a stable id per replica, which Compose
  `--scale` doesn't provide.
- Gateway fan-in: a reply has to reach the gateway instance that is holding the HTTP request. Keep
  the broadcast, or give each gateway instance its own reply partition or topic?
- Polling: what interval balances load against latency? When does it make sense to switch to
  long-polling, which needs no WebSocket?
- Join tokens: signed by director with a shared key (so the gameserver checks them offline), or just
  compared against the list in `match.allocated`?
- Matchmaking: is one owner per queue partition enough? The tickets live in the service's shared Redis,
  so they survive a rebalance. Is it safe for two instances to briefly both own a queue during the
  handoff? (Use a fencing token or a Lua check-and-set.)
- Redis durability: is `appendfsync everysec` with rebuild-from-Kafka enough for director, or should
  match records move to MongoDB?
- Outbox ordering: with several relay instances, two outbox records with the same key can be
  published out of order. Each claim method splits work by record, not by key: `SKIP LOCKED`, the
  Mongo leases, and the Redis stream consumer group. Options: one active relay per service (a leader
  lease), or relays that each own a hash range of keys. M2's per-player and per-match flows will
  need one of these.
- Do we need ordered, exactly-once handling anywhere, or is idempotent at-least-once enough everywhere?
- Schema evolution: is `version` in the envelope enough, or do we use protobuf with a schema registry?
- Language: this repo uses C++ because it's quickest for me, but my prep notes lean toward Rust or Go for a
  QGS backend. Be ready to defend whichever I recommend to Mark.
- Is the match result trusted? The gameserver is the authority; how much should we validate?
