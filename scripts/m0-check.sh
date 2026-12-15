#!/bin/sh
# M0 check: every store must receive every ping each store sent, exactly once.
# Pauses all pingers (touches /tmp/pause in every echo container), waits for the counters to
# converge, prints them, then resumes the pingers.
#   usage (WSL, repo root): docker compose --profile echo up -d --build
#                           sh scripts/m0-check.sh [timeout_seconds]
set -eu
cd "$(dirname "$0")/.."

STORES="pg mongo redis"
TIMEOUT=${1:-60}

echo_containers() {  # every replica of every echo service
    for s in echo-pg echo-mongo echo-redis; do
        docker ps -q --filter label=com.docker.compose.project=toy --filter label=com.docker.compose.service=$s
    done
}
pause()  { for c in $(echo_containers); do docker exec "$c" touch /tmp/pause; done; }
resume() { for c in $(echo_containers); do docker exec "$c" rm -f /tmp/pause; done; }

counters() {  # "name value" lines for one store
    case $1 in
        pg)    docker compose exec -T echo-pg-db psql -U toy -d echo -At -F ' ' \
                   -c "SELECT name, value FROM echo_counters" ;;
        mongo) docker compose exec -T echo-mongo-db mongosh echo --quiet --eval \
                   'db.counters.find().forEach(d => print(d._id + " " + d.value))' ;;
        redis) docker compose exec -T echo-redis-db redis-cli HGETALL echo:counters | paste -d ' ' - - ;;
    esac
}

snapshot() { for s in $STORES; do counters "$s" | sed "s/^/$s /"; done; }
get() { awk -v s="$1" -v k="$2" '$1 == s && $2 == k { print $3 }' "$SNAP"; }

SNAP=$(mktemp)
trap 'resume; rm -f "$SNAP"' EXIT
pause
echo "pingers paused; waiting up to ${TIMEOUT}s for every store to catch up..."

deadline=$(( $(date +%s) + TIMEOUT ))
while :; do
    snapshot > "$SNAP"
    behind=0; over=0
    for from in $STORES; do
        sent=$(get "$from" sent); sent=${sent:-0}
        for to in $STORES; do
            got=$(get "$to" "recv:$from"); got=${got:-0}
            [ "$got" -lt "$sent" ] && behind=1
            [ "$got" -gt "$sent" ] && over=1
        done
    done
    [ "$behind" -eq 0 ] || [ "$(date +%s)" -ge "$deadline" ] && break
    sleep 1
done

printf '%-7s %8s %10s %10s %10s\n' store sent recv:pg recv:mongo recv:redis
for s in $STORES; do
    printf '%-7s %8s %10s %10s %10s\n' "$s" "$(get "$s" sent)" \
        "$(get "$s" recv:pg)" "$(get "$s" recv:mongo)" "$(get "$s" recv:redis)"
done
echo "(row = a store's counters; each recv:X column must equal X's sent)"

if [ "$over" -eq 1 ]; then echo "FAIL: a store counted more pings than were sent (double processing)"; exit 1; fi
if [ "$behind" -eq 1 ]; then echo "FAIL: not converged after ${TIMEOUT}s (lost or stuck messages)"; exit 1; fi
echo "OK: every ping delivered to every store exactly once"
