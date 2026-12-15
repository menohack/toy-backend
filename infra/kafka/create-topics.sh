#!/bin/sh
# Creates every topic the system uses. Idempotent; runs once per `docker compose up`.
# Format: <topic> <partitions> [extra kafka-topics.sh args...]
set -eu
BOOTSTRAP=kafka:9092
KT=/opt/kafka/bin/kafka-topics.sh

create() {
    topic=$1; partitions=$2; shift 2
    $KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
        --topic "$topic" --partitions "$partitions" --replication-factor 1 "$@"
}

HOUR_MS=3600000

# M0
create echo.ping 6

# M1
create gateway.inbound 6 --config retention.ms=$HOUR_MS   # replies: useless once the request times out
create account.requests 6 --config retention.ms=$HOUR_MS  # carries passwords: keep on disk briefly
create account.created 6

# M2
create matchmaking.requests 6 --config retention.ms=$HOUR_MS
create match.formed 6
create match.allocated 6
create match.completed 6
create gameserver.heartbeat 6 --config retention.ms=$HOUR_MS   # only the latest one matters

# M3
create profile.requests 6 --config retention.ms=$HOUR_MS
create inventory.requests 6 --config retention.ms=$HOUR_MS
create leaderboard.requests 6 --config retention.ms=$HOUR_MS
create profile.updated 6 --config cleanup.policy=compact   # latest snapshot per player: projections replay it
create inventory.changed 6

# M4
create store.requests 6 --config retention.ms=$HOUR_MS
create liveops.requests 6 --config retention.ms=$HOUR_MS
create inventory.commands 6
create store.order.completed 6
create liveops.config 1 --config cleanup.policy=compact   # tiny; one partition = one total order

echo "topics:"
$KT --bootstrap-server "$BOOTSTRAP" --list
