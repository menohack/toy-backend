# Toy Game Backend — Design (North Star)

Status: draft v0.6 · Owner: James · Living doc, update as decisions change.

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
| **profile** | Player profile: level/XP, MMR (multiplayer Elo, zero-sum), win/loss record. | **MongoDB:** one document per player, with a `rev` bumped on every change | `profile.requests`, `account.created`, `match.completed` | `profile.updated` (full snapshot + `rev`, compacted), replies |
| **inventory** | Wallet (soft currency) and items, with an append-only ledger. Starter coins on signup, rewards per match, debits for purchases. | **Postgres:** wallets, items, ledger (unique per player + reason + ref) | `inventory.requests`, `inventory.commands` (purchases, idempotent on `order_id`), `account.created`, `match.completed` | `inventory.changed`, replies |
| **store** | Catalog and purchase orders; runs the purchase saga. Prices follow the live sale. | **Postgres:** catalog, orders (unique per player + `Idempotency-Key`) | `store.requests`, `inventory.changed`, `liveops.config` | `inventory.commands`, `store.order.completed`, replies |
| **matchmaking** | Holds the ticket queue and groups players into matches by MMR. One instance runs the matcher per queue (a Redis lease); the others stand by. | **Redis:** ticket hashes (expire by TTL), a ZSET per queue scored by MMR, one searching ticket per player, MMR projection (a hash) | `matchmaking.requests`, `profile.updated` *(M3)*, `match.allocated` | `match.formed`, replies (ticket status, with the server address and join token once ready) |
| **director** | Match lifecycle: assigns a game server to each match, issues a join token per player, and tracks server health. Parks matches in a FIFO when every server is full. | **Redis:** a ZSET of servers scored by last heartbeat (stale = dead), a hash per server (address, capacity, slots in use), match hashes, the pending FIFO | `match.formed`, `gameserver.heartbeat` (every instance reads all), `match.completed` | `match.allocated` |
| **gameserver** | Fake simulation. Clients connect over UDP and present a join token, the server "plays" the match for a few seconds, then reports the result. | — (in-memory) | `match.allocated` (every instance reads all, keeps its own) | `gameserver.heartbeat` (UDP address, capacity, boot id), `match.completed` — both produced directly |
| **leaderboard** | Ranked views of players: boards `mmr`, `xp` and `wins`. | **Redis:** a ZSET per board, names, each player's applied `rev` | `profile.updated`, `leaderboard.requests` | replies |
| **liveops** | Remote config and timed events: `xp_multiplier`, `store.discount_pct`, `queues.closed`, each optionally with an `until`. Validates keys and values. | **MongoDB:** one document per key, with a `rev` | `liveops.requests` (admin sets, player gets) | `liveops.config` (compacted, 1 partition), replies |
| **telemetry** | Reads every *fact* topic and rolls the events up into per-minute KPIs: signups, matches per queue, queue wait p50/p95, coins granted, orders and coins spent. MongoDB stands in for a data warehouse. | **MongoDB:** raw events (`_id` = `event_id`, TTL 7 days), `kpi_minute` rollups | a regex over the fact topics (never requests or replies: they carry passwords and tokens) | — |
| **botclient** *(tool)* | Load generator: simulated players that sign up, queue, play and buy. | — | — (HTTP to gateway, UDP to gameserver) | — |

`liveops.config` is a compacted topic. Profile (XP multiplier), store (prices) and matchmaking (which
queues are open) each read it from the beginning on startup and keep the latest values in memory
(`toy::LiveConfig`, a broadcast consumer per instance). An entry with `until` stops applying at that
time by itself, so a timed event needs no second publish to end it.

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
  compacted by `player_id`. Measured in M3: after wiping leaderboard's Redis and resetting its offsets,
  it rebuilt 4,100 players in about 19s and matched profile exactly.
- **matchmaking:** lost tickets are dropped, and those players queue again.
- **director:** the server list rebuilds itself from heartbeats within one interval. Active matches
  would be rebuilt from the `match.*` topics *(not built yet)*.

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
    gw -- inventory.requests --> inv
    gw -- store.requests --> store
    gw -- matchmaking.requests --> mm
    gw -- leaderboard.requests --> lb
    gw -- liveops.requests --> lo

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

    acc & prof & store & mm & dir & lb & inv & lo -.->|"gateway.inbound (replies)"| gw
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
- **Two ways to consume.** Most consumers share a group, so the instances *split* the partitions.
  Three *broadcast* instead (a group per instance, from `latest`, no commits), because the message
  is for one specific instance or every instance needs it:
  - gateways read every reply and keep their own;
  - gameservers read every `match.allocated` and keep the ones naming them;
  - directors each read every heartbeat, so one director dying can't stall liveness (see M2).

  A broadcast consumer only becomes ready, and advertises itself, once its partitions are assigned.
- **Projections are version-gated, not ordered.** Several outbox relays can publish one entity's
  events out of order, and a crashed relay republishes. So a snapshot event carries the entity's
  `rev`, and a projection applies it only if it is newer than what it holds. The check is
  idempotent and order-insensitive at once, so leaderboard and matchmaking's MMR projection need no
  inbox. It works because the events are full snapshots, not deltas. Deltas (inventory's ledger,
  telemetry's `$inc`) go through an inbox instead.
- **Events from different topics have no order.** A player's `match.completed` can be handled before
  their `account.created`, so profile and inventory upsert: whichever arrives first creates the
  record.
- **Never block a consumer on a resource.** A handler that can't proceed (no free gameserver) parks
  the work in its store and returns. Retrying in place would hold back every later message on that
  consumer, including the one that frees the resource (M2's deadlock).
- **When a publish goes through the outbox:** only when it must be atomic with a state change. A
  signup writes the account, `account.created` and its reply in one transaction. Read-only replies
  (login, get) are produced directly. The gateway and gameserver have no store, so they produce
  directly. A gameserver keeps a result in memory until Kafka confirms it, and retries with the same
  `event_id`.
- **Async actions:** a request that starts long-running work, such as joining a queue or placing an
  order, gets an immediate reply carrying an id, and the gateway returns `202`. Each poll after that is
  an ordinary request/reply.
- **Partitions:** 6 per topic to start. That's more than we expect to run per service, so scaling up
  has room.
- **Retention:** `gateway.inbound`, `*.requests` and `gameserver.heartbeat` keep messages for 1
  hour. A reply or heartbeat is useless once it is old, and signup/login requests carry passwords, so
  they shouldn't sit on disk. *(Production would carry credentials over a direct TLS call to auth, not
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
   1. The client sends `POST /matchmaking/tickets {queue}`. The gateway publishes it to
      `matchmaking.requests`, keyed by `player_id` so one player's create and cancel stay in order.
      The client gets back `202 {ticket_id}`. A player has one searching ticket at a time, so a retry
      after a `504` returns the same ticket.
   2. The client polls `GET /matchmaking/tickets/{id}`.
   3. The matcher for that queue (whichever instance holds the queue's Redis lease) groups tickets
      by MMR and publishes `match.formed`, keyed by `match_id`. Director picks the least-loaded
      gameserver with a recent heartbeat, or parks the match until one frees up, and publishes
      `match.allocated{server_addr, players + join_tokens}`, keyed by `match_id`.
   4. Matchmaking also consumes `match.allocated` and stores the address and the player's token on
      the ticket. The client's next poll returns `ready` with both.
   5. The client connects to the gameserver over UDP and presents its token. The gameserver checks
      it against the `match.allocated` it received. It starts when everyone has joined (or after a
      20s join window), plays, and publishes `match.completed`. Clients get their result over UDP.
   6. Profile updates XP and MMR and publishes `profile.updated`, which feeds leaderboard and
      matchmaking's MMR projection. Inventory grants rewards, and director closes the match.
   7. The client polls profile and inventory to see the results.
3. **Purchase.** The client sends `POST /store/orders` and gets back `202 {order_id}`. Store creates
   the order as PENDING and sends `inventory.commands{debit+grant, order_id}`. Inventory applies it in
   one transaction, idempotent on `order_id`, and publishes
   `inventory.changed{order_id, ok|insufficient_funds}`. Store marks the order COMPLETE or FAILED. The
   client polls `GET /store/orders/{id}`. *A saga in miniature.* Every step is one local transaction
   plus an outboxed message, so no step can fail halfway and nothing ever needs compensating: the saga
   can only wait. The client sends an `Idempotency-Key`, so retrying a timed-out `POST` returns the
   first order instead of buying twice.
4. **Failure: a gameserver dies.** The clients' UDP traffic stops. Director notices the missing
   heartbeats (6s), drops the server and marks its matches `lost`. A restarted server is spotted by its
   new boot id. *Not built yet:* publishing `match.aborted`, so matchmaking can mark the tickets and
   the players re-queue. Today their clients just time out.

## Tech stack

- C++26 and CMake, built inside Docker with no vcpkg. Clang 23 is the default compiler, and
  `--build-arg COMPILER=g++-14` picks GCC. Ubuntu 24.04 packages provide most
  libraries; mongo-cxx-driver and redis-plus-plus are built from source in a cached `deps` stage.
  All of the build's inputs are pinned: packages come from Ubuntu's snapshot archive at a fixed time,
  and the rest is pinned by hash or commit. The Compose images are pinned by digest.
  There's one root `Dockerfile`, and `--build-arg SERVICE=<name>` picks which service it builds.
- Kafka client: librdkafka through its plain C++ API, wrapped in `libs/common/kafka`.
- Stores: libpqxx (Postgres), mongo-cxx-driver (MongoDB), redis-plus-plus (Redis, built on hiredis).
- JSON: nlohmann/json. Auth: OpenSSL (HMAC for JWTs, PBKDF2 for passwords), in `libs/auth`.
- HTTP at the gateway: cpp-httplib. Each in-flight request holds one worker thread (64 per instance)
  while it waits for its Kafka reply: simple, but it caps concurrency. Boost.Beast with async waits
  would remove the cap.
- Load balancer: HAProxy in front of the gateways. It finds the replicas through Docker DNS and
  health-checks `/healthz`. A cpp-httplib worker belongs to one connection until it closes, idle or
  not, so HAProxy closes each gateway connection after its response and sends a gateway at most 60
  requests at once. The rest wait in HAProxy for up to 10s, then get `503`. The spare workers answer
  the health check: without one, a busy gateway looks dead and leaves the rotation.
- UDP at the gameserver: plain POSIX sockets, one text line per datagram. One thread receives
  packets and advances the matches.
- One binary per target in `build/bin/`, which the Dockerfile copies out. botclient (`tools/`)
  is built the same way.
- Infra: one Kafka broker in KRaft mode and one store container per service. MongoDB runs as a
  single-node replica set and Redis with AOF on. All of it runs in Docker Compose on WSL2, optionally
  with Redpanda Console to look at topics.
- Gameserver ports: scaled gameservers can't all bind the same host port. So each advertises its
  container address in its heartbeat, and botclient runs inside the Compose network to reach them. In
  production, a fleet manager (Agones, or AccelByte's equivalent) would assign public ports.

## Running (from WSL, repo root)

```
docker compose up -d --build                                  # the game backend, on :8000
docker compose up -d --scale gateway=3 --scale account=2 \
    --scale matchmaking=2 --scale director=2 --scale gameserver=3 \
    --scale profile=2 --scale inventory=2 --scale leaderboard=2 --scale store=2   # more instances
docker compose logs -f account                                # a service's logs
python3 tests/m1_test.py                                      # signup/login/me + burst (BURST=200), via the LB
python3 tests/m2_test.py                                      # ticket API + full match loop (BOTS=40)
python3 tests/m3_test.py                                      # read APIs, projections agree, ledgers balance
python3 tests/m4_test.py                                      # purchases, live ops, money adds up across services
curl -X PUT localhost:8000/admin/liveops/xp_multiplier -H "X-Admin-Key: dev-admin-key" \
     -d '{"value": 2, "until": "2026-12-31T23:59:59Z"}'   # start a double-XP event
python3 tools/kpis.py [minutes]                               # telemetry's per-minute KPIs
docker compose run --rm --build botclient --bots 200          # simulated players (inside the network)
docker compose --profile echo up -d --build                   # M0 echo services (off by default)
python3 tests/m0_test.py                                      # outbox→Kafka→inbox, exactly once
docker compose --profile tools up -d console                  # topic browser on :8080
docker compose --profile echo down -v                         # stop everything and wipe all data
```

### Several stacks at once

Each session works in its own workspace: a git worktree in `.claude/worktrees/<name>` with its own
stack. From WSL, or from Windows with `python`, at the repo root:

```
python3 tools/workspace.py new <name>       # branch claude/<name> off origin/master, or prepare an existing worktree
python3 tools/workspace.py list             # every worktree, its containers and its gateway's address
python3 tools/workspace.py remove <name>    # stack, data, images, build cache and worktree; the branch stays
```

- **Isolated by the directory.** Compose names the project after the directory, which separates
  containers, networks and volumes. Images are `toy/<service>:<project>`.
- **One build tree per project.** ninja decides what to rebuild by timestamp, so two checkouts
  sharing a build cache could put one's code into the other's binaries. The price is a full compile
  for a workspace's first build.
- **Free host ports.** `new` writes a `.env` that asks Docker for them, so only the main checkout uses
  `:8000` and `:8080`. The tests ask Compose for their own stack's address;
  `docker compose port lb 8000` prints it.
- **Memory is the limit.** Every stack runs its own Kafka and stores: `docker compose stop` one that
  is idle.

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
infra/haproxy/      # load balancer config for the gateway replicas
.github/workflows/  # CI: tools/presubmit.py on every pull request and on master
tests/              # end-to-end tests per milestone, run against the running stack
tools/botclient/    # simulated players: HTTP to the gateway, UDP to gameservers
tools/create-topics/  # creates every topic in topics.hpp; Compose runs it as kafka-init
tools/kpis.py       # telemetry's per-minute KPIs
tools/workspace.py  # a worktree with its own stack, per session
```

## Milestones

- **M0 Skeleton ✅** Compose with Kafka, `libs/common`, and an echo service that proves the
  outbox→Kafka→inbox path. Run it once against each store (Postgres, MongoDB and Redis), so all three
  adapters are proven before any real service is built.
  - *How:* `services/echo` runs as `echo-pg`, `echo-mongo` and `echo-redis`. Each one pings through
    its own outbox and consumes every store's pings through its inbox. `tests/m0_test.py` pauses
    the pings and checks that each store received every ping exactly once.
  - *Result:* 7 instances (pg×3, mongo×2, redis×2) went through 9 `kill -9`/restart cycles under
    load. Every store still received every ping exactly once, and the inboxes skipped 381
    redeliveries.
  - *Learned:* `docker kill` doesn't trigger a restart policy, so simulate a crash with kill then
    `docker start`. Rebalances cause commit failures ("generation id is not valid"), and the
    redeliveries that follow are what the inbox exists for.
- **M1 Login ✅** gateway + account; request/reply over Kafka.
  - *How:* clients reach HAProxy on `:8000`, which spreads requests across the gateways. Account
    (Postgres) handles `account.signup`, `account.login` and `account.get`. `tests/m1_test.py`
    covers the happy paths, the error paths (409, 400, 401, a tampered token), a burst of 200
    signups and 200 logins, one `account.created` per signup, and more open connections than the
    gateways have workers.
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
- **M2 Match loop ✅** matchmaking → director → gameserver → `match.completed`.
  - *How:* two queues, `duel` (2 players) and `brawl` (4). The matcher sorts a queue by MMR and takes
    the first group whose spread the longest-waiting ticket accepts (50 MMR, +50 per second waited).
    MMR is a stable placeholder per player (800–1200) until profile publishes real MMR in M3.
    `tools/botclient` plays as N players: signup, queue, poll, UDP join, result. `tests/m2_test.py`
    tests the ticket API, runs the bots, then checks that each match has exactly one
    `match.formed`, `match.allocated` and `match.completed`, and that director freed every slot.
  - *Result:* every check passed with gateway×3, matchmaking×2, director×2 and gameserver×3. With
    200 bots, I killed (`kill -9` + restart) the matchmaking instance holding the lease and a director
    mid-run: 200/200 bots finished, there were 75 matches with exactly one event each per topic, and
    the lease moved in about 3s. Queue time was p50 13s with 3 gameservers (24 slots for 75
    matches) and p50 1.1s with 10. Killing two gameservers mid-match lost their 16 players. That's
    expected until `match.aborted` exists.
  - *Learned:*
    - **Don't block a consumer on a resource.** The first director retried "no free server" in place.
      That blocked the same consumer that reads `match.completed`, the only thing that frees a server,
      so the fleet sat at 24/24 forever. Now matches wait in a Redis FIFO instead.
    - **A failure detector must be slower than the path it watches.** Killing one director stalled its
      share of the heartbeat partitions for the 10s session timeout. The other director then declared
      two healthy servers dead (6s timeout) and reset their slot counts while their matches were still
      running. Fix: every director reads every heartbeat, and a director that hears nothing at all
      doesn't reap. The gameserver's join window went from 10s to 20s for the same reason: a
      matchmaking failover can delay "ready" by about 10s.
    - **Make the client retry safe, then retry.** One searching ticket per player means a 504'd
      `POST /matchmaking/tickets` can simply be repeated.
    - **Leases plus check-and-set.** The lease keeps one matcher per queue. The `form_match` script
      only matches tickets that are still `searching`, so it stays correct even while two instances
      overlap during a handoff.
    - **`compose run` reconciles dependencies.** botclient depending on `lb` scaled the gateways back
      to 1. It has no `depends_on` now.
- **M3 Consumers ✅** profile, inventory, leaderboard and telemetry, all reacting to events.
  - *How:* `account.created` creates a profile (MMR 1000) and a wallet (500 coins).
    `match.completed` applies XP, Elo MMR and coins (win 100, loss 30, a trophy for a win).
    `profile.updated` feeds leaderboard and matchmaking's MMR, which replaces M2's placeholder.
    New routes: `GET /profile`, `/inventory` and `/leaderboards/{mmr|xp|wins}`. Each bot now waits
    until its profile and inventory show its match. `tests/m3_test.py` also checks that every
    projection equals profile, every wallet equals its ledger, and telemetry has every match.
  - *Result:*
    - **Backfill for free.** New consumer groups start at `earliest`, so on first start profile and
      inventory built 3,800 players from M1/M2's retained events, and matchmaking projected every MMR.
    - **Read-your-writes lag:** a match's result reached both profile and inventory in p50 0.07s.
    - **Chaos:** I killed profile and inventory mid-run with 200 bots. All 200 still converged, though
      p95 lag rose to 12.7s, about the 10s consumer session timeout. Projections still matched, every
      wallet balanced, and MMR stayed zero-sum.
    - **The `rev` gate at work.** The killed Mongo relay republished 38 `profile.updated` messages,
      and the gate dropped them all. I saw no reorders, and every player's last message in the log is
      their newest, so compaction keeps the right one.
  - *Learned:*
    - **Snapshots + `rev` beat ordering.** A projection that applies only newer snapshots needs no
      inbox, no ordered relay and no single consumer.
    - **Derived events are timestamped when they're derived.** The backfill put 1.9M "coins granted"
      into the minute inventory replayed history, not the minutes the matches were played. KPIs
      should bucket by the *causing* event's time (or carry it), as a warehouse would.
    - **A stale image ran silently.** A failed multi-service `compose build` exported some images
      and not others, so matchmaking kept running M2 code. That showed up only as wrong data. Fix in
      a real pipeline: tag images by git SHA and log the version at startup.
    - **Replay speed is the commit rate.** Rebuilding the leaderboard ran at about 300 messages/s,
      because the consumer commits synchronously after every message. Batching commits (or async
      commits) is the obvious lever.
- **M4 Economy and live ops ✅** the store purchase saga, plus liveops config.
  - *How:* store (Postgres) writes a PENDING order and outboxes `inventory.commands` in one
    transaction. Inventory debits and grants under `SELECT … FOR UPDATE`, or refuses, and publishes
    the outcome on `inventory.changed`. Store moves the order out of PENDING exactly once. Liveops
    (MongoDB) validates and stores config, then publishes it to the compacted, single-partition
    `liveops.config`. Every instance of profile, store and matchmaking follows that topic.
    Admins use `PUT /admin/liveops/{key}` with an `X-Admin-Key` header. Each bot now also buys a sword
    (must complete) and a gold skin (must fail). `tests/m4_test.py` also tests a sale that ends on
    its own, a closed queue, and a double-XP run. It then checks that store's completed orders match
    inventory's purchase ledger row for row.
  - *Result:*
    - **Purchases are fast:** an order settles in p50 0.2s.
    - **Config is live:** every store instance applied a sale in under a second. The sale ended at
      its `until` with no second publish.
    - **Chaos:** I killed store-1 and inventory-1 while 200 bots were shopping. All 200 bots
      succeeded. 957 completed orders matched 957 ledger rows, no order was left PENDING, and no
      wallet was out of balance.
    - **Retries:** the stalled partitions made 9 order creates time out. The bots retried them with the
      same `Idempotency-Key`, and none became a second purchase.
  - *Learned:*
    - **A 504 doesn't mean it failed.** The timed-out request is still in Kafka and will run. Before
      idempotency keys, a retry made a second order, and the M4 check caught the shield bought twice.
      The inbox can't help, because a retry is a new request with a new `event_id`. Only a key from
      the client ties the two together.
    - **A lost message is repaired by the player's next request, not by a poller.** The outbox deletes
      a row once Kafka acks it, but with one broker and no fsync per message, an acked message can be
      lost if the host crashes. That is rare, so there is no background job. Instead a player may have
      only one PENDING order (a unique index), and any request that finds it PENDING for over
      `PENDING_RESEND_AFTER_SECONDS` (10s default), a poll on the order or a new `POST /store/orders`,
      sends its command again. A new `POST` while an order is pending gets `409` with that order's id.
      The resend is a new command with a new `event_id`, so inventory's inbox doesn't swallow it.
      Inventory's ledger (unique on `order_id`) repeats the first outcome instead of charging again.
      Limits: a player who never comes back leaves the order PENDING (and `store.order.completed`
      unsent). If the first attempt was refused for insufficient funds and that reply was lost, the
      resend can succeed after the player earns more coins.
    - **A saga with no compensation.** Inventory's refusal and store's FAILED are ordinary outcomes,
      not rollbacks. Store never writes an order that inventory has to undo, because the only step
      that can say no (the balance check) runs first, and the debit happens in the same transaction.
      This holds while one service decides; a second check in another service (say, a stock limit)
      would bring compensation back.
    - **Prices are fixed when the order is placed.** The sale price is in the order and the command,
      so ending a sale mid-saga can't change what a player pays. XP is the opposite: the multiplier
      in force when profile *processes* the match applies. A backlog after a double-XP event ends
      would pay normal XP. The fix is to put the multiplier on `match.completed` (director reads
      the config) or compare it to the match's time.
    - **The stale-image problem came back.** One failed service in a multi-service `compose build`
      left the gateway image old, and the symptom was again only wrong data.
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
| Multiplayer sessions | director + gameserver; clients play over UDP and join with a token; heartbeats with a boot id; matches wait in a FIFO when the fleet is full; `match.aborted` | Buy dedicated-server fleet management early; build director logic only if it's a differentiator |
| Matchmaking | matchmaking: a matcher per queue behind a Redis lease, check-and-set to form matches, MMR window that widens with wait time, MMR projection | Buy first, build once custom rules matter |
| Player data / persistence | One store per service: Postgres for money and identity, MongoDB for player documents, Redis for short-lived state that can be rebuilt; outbox/inbox; projections | Buy IAM and cloud save; build the game-specific data |
| Live ops | liveops + compacted `liveops.config` | Build; it's cheap and tied to the game design |
| Telemetry | telemetry taps the fact topics → raw events + per-minute KPIs; never requests (credentials) | Pipe events to a warehouse; build dashboards only |
| Cost and scaling | `--scale`, partitions as the ceiling, stateless gateway | — |
| Release pipeline | Section above | Buy CI; build the deploy scripts |

**Staffing talk track (team of about 3 backend engineers):**
1. Platform: gateway, account, `libs/common`, infra/CI, telemetry.
2. Online gameplay: matchmaking, director, gameserver integration.
3. Economy and live ops: profile, inventory, store, liveops.

The first hire beyond that is an SRE/devops engineer, once there are real players.

## Open questions

- Client retries after a timeout: M4 answered this for purchases. Store keeps the client's
  `Idempotency-Key` on the order and answers a retry with the first order. Should the gateway do this
  generically for every `POST`, with a reply cache keyed by player and key?
- Admin auth is one shared key. Production needs SSO, roles, and an audit trail for config changes
  (liveops already records `updated_by`). Should config changes go through review, like a deploy?
- A just-started instance runs on default config until it has replayed `liveops.config`. Should
  readiness wait for the replay to reach the topic's end offset?
- Faster restarts: static group membership (`group.instance.id`) would let a restarted instance
  take its partitions back without a rebalance. That needs a stable id per replica, which Compose
  `--scale` doesn't provide.
- Gateway fan-in: a reply has to reach the gateway instance that is holding the HTTP request. Keep
  the broadcast, or give each gateway instance its own reply partition or topic?
- Polling: what interval balances load against latency? When does it make sense to switch to
  long-polling, which needs no WebSocket?
- ~~Join tokens: signed, or compared against `match.allocated`?~~ M2 compares them against the list
  in `match.allocated`, which the gameserver already has to read. Signed tokens would only matter
  if the gameserver could get a join before its allocation.
- ~~Matchmaking ownership?~~ M2: a Redis lease per queue (3s TTL) picks the matcher, and the
  `form_match` check-and-set keeps an overlap during a handoff safe. Requests are keyed by player,
  not queue.
- Aborted matches (M5): director marks a dead server's matches `lost` but tells no one. It should
  publish `match.aborted`, matchmaking should mark the tickets, and clients should re-queue.
  Today clients poll a server that no longer knows the match until they time out.
- Gameserver capacity is enforced only by director's count. Should the gameserver refuse
  allocations past its capacity, and how would director learn of that?
- Broadcast fan-out: every gameserver reads every `match.allocated`. That is fine for tens of
  servers. For thousands, use a topic or partition per fleet region, or a pull (the gameserver asks
  for work), as Agones does.
- Capacity planning: queue time was set by server slots, not by matchmaking. 24 slots gave p50
  13s; 80 slots gave 1.1s. Autoscaling the fleet on director's pending-FIFO length is the obvious
  signal.
- Redis durability: is `appendfsync everysec` with rebuild-from-Kafka enough for director, or should
  match records move to MongoDB?
- Outbox ordering: with several relay instances, two outbox records with the same key can be
  published out of order. Each claim method splits work by record, not by key: `SKIP LOCKED`, the
  Mongo leases, and the Redis stream consumer group. Options: one active relay per service (a leader
  lease), or relays that each own a hash range of keys. M2 avoided the problem: each match emits
  one event per topic, and replies go to a waiting caller. M3 answered it for snapshots: consumers
  gate on `rev`. One hole remains. If a reorder leaves an *older* snapshot last in the log,
  compaction keeps that one, and a replay restores stale data. That didn't happen in M3's chaos
  run. Closing it for good needs an ordered relay (one per key range).
- Consumer throughput: every consumer commits synchronously per message, about 300 messages/s
  when replaying. Should handlers batch (a transaction per poll batch) and commit asynchronously?
- CCU isn't measured yet. Should it come from director (players in allocated matches) or from
  gameserver heartbeats (each reports its players)?
- Do we need ordered, exactly-once handling anywhere, or is idempotent at-least-once enough everywhere?
- Schema evolution: is `version` in the envelope enough, or do we use protobuf with a schema registry?
- Language: this repo uses C++ because it's quickest for me, but my prep notes lean toward Rust or Go for a
  QGS backend. Be ready to defend whichever I recommend to Mark.
- Is the match result trusted? The gameserver is the authority; how much should we validate?
