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

# M0
create echo.ping 6

echo "topics:"
$KT --bootstrap-server "$BOOTSTRAP" --list
