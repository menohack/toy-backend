# Architecture guardrails

DESIGN.md is the source of truth; these are the rules from it that a change must never break. If a
task seems to need breaking one, stop and ask.

## Ground rules

1. **Each service owns its datastore.** No service reads another service's store. Use its events or
   a projection built from them.
2. **Services talk only through Kafka.** The only exceptions are client↔gateway (HTTP/JSON) and
   client↔gameserver (UDP).
3. **No server push.** Long-running actions return `202` with an id; the client polls.
4. **At-least-once, so idempotent.** A state change and the facts it produces are written together
   through the transactional outbox. Consumers dedupe through an inbox in the same atomic write, or,
   for full snapshots, apply only a newer `rev`.
5. **Partition key = the entity whose order matters** (`player_id`, `match_id`, `queue_id`).
6. **Everything scales horizontally.** Code must be correct with N instances of every service. No
   in-process state may assume it is the only instance unless it holds a lease, and DESIGN.md says
   why.

## Messaging

- Topic names are `<domain>.<noun|event>`: `*.requests` (gateway→service, replied to), `*.commands`
  (service→service), past-tense events for facts.
- Every message uses the shared envelope (`toy::Envelope`); replies set `causation_id` to the request's
  `event_id` and are keyed by `reply_to`.
- Never block a consumer on a missing resource. Park the work in the store and return.
- Events from different topics have no order: handlers upsert, whichever arrives first.
- Publish through the outbox only when the publish must be atomic with a state change; read-only
  replies are produced directly.
- Reuse `libs/common` and the store libraries (outbox, inbox, relay, Kafka wrapper).
- Credentials never go into events, and telemetry never reads `*.requests`.

## Changing contracts

- Events and schemas change as in the kit's [zero-downtime changes](../../kit/docs/microservices.md#zero-downtime-changes).
  A breaking event change gets a new envelope `version`.
- A new topic is added to `infra/kafka/create-topics.sh` and `libs/common/include/toy/common/topics.hpp`.
- A new service, topic or flow is added to DESIGN.md (services, graph, key flows) in the same change.
