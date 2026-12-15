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

echo "topics:"
$KT --bootstrap-server "$BOOTSTRAP" --list
