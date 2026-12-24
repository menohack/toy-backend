#!/bin/sh
# M2 check: the ticket API (create, duplicate, cancel, errors), then a botclient run through the
# whole match loop, then that every match it played produced exactly one match.formed,
# match.allocated and match.completed event, and that director freed every server slot.
#   usage (WSL, repo root):
#     docker compose up -d --build --scale gateway=3 --scale matchmaking=2 --scale director=2 --scale gameserver=3
#     sh scripts/m2-check.sh [bots]
set -eu
cd "$(dirname "$0")/.."

URL=${URL:-http://$(docker compose port lb 8000)}
BOTS=${1:-40}
RUN=m$(date +%s)
fail=0

req() {  # req METHOD PATH [JSON] [TOKEN] -> "<status> <body>"
    tmp=$(mktemp)
    code=$(curl -s -o "$tmp" -w '%{http_code}' -X "$1" "$URL$2" \
        ${3:+-H 'Content-Type: application/json' -d "$3"} ${4:+-H "Authorization: Bearer $4"})
    echo "$code $(cat "$tmp")"; rm -f "$tmp"
}
expect() {
    got=${3%% *}
    if [ "$got" = "$1" ]; then echo "ok   $2 -> $got"; else echo "FAIL $2 -> $3 (want $1)"; fail=1; fi
}
field() { echo "$1" | sed -n "s/.*\"$2\":\"\([^\"]*\)\".*/\1/p"; }
signup() { field "$(req POST /signup "{\"username\":\"${RUN}_$1\",\"password\":\"password-$1\"}")" token; }

echo "waiting for a ready gateway behind the load balancer..."
for _ in $(seq 60); do [ "$(req GET /healthz | cut -c1-3)" = 200 ] && break; sleep 1; done

echo "== ticket API"
a=$(signup alice); b=$(signup bob)
# brawl needs 4 players, so a lone ticket stays searching long enough to poke at
r=$(req POST /matchmaking/tickets '{"queue":"brawl"}' "$a"); expect 202 "create ticket" "$r"
t=$(field "$r" ticket_id)
r2=$(req POST /matchmaking/tickets '{"queue":"brawl"}' "$a"); expect 202 "create again" "$r2"
[ "$(field "$r2" ticket_id)" = "$t" ] || { echo "FAIL second create made a new ticket: $r2"; fail=1; }
r=$(req GET "/matchmaking/tickets/$t" "" "$a"); expect 200 "get ticket" "$r"
[ "$(field "$r" status)" = searching ] || { echo "FAIL want status searching: $r"; fail=1; }
expect 404 "someone else's ticket"  "$(req GET "/matchmaking/tickets/$t" "" "$b")"
expect 404 "cancel someone else's"  "$(req DELETE "/matchmaking/tickets/$t" "" "$b")"
expect 400 "unknown queue"          "$(req POST /matchmaking/tickets '{"queue":"nope"}' "$a")"
expect 401 "no token"               "$(req POST /matchmaking/tickets '{"queue":"duel"}')"
expect 200 "cancel"                 "$(req DELETE "/matchmaking/tickets/$t" "" "$a")"
expect 409 "cancel again"           "$(req DELETE "/matchmaking/tickets/$t" "" "$a")"
r=$(req GET "/matchmaking/tickets/$t" "" "$a")
[ "$(field "$r" status)" = cancelled ] || { echo "FAIL want status cancelled: $r"; fail=1; }

echo "== botclient: $BOTS bots"
out=$(mktemp)
docker compose --profile tools build -q botclient >/dev/null 2>&1
docker compose run --rm -T botclient --bots "$BOTS" >"$out" 2>/dev/null || fail=1
grep -v '^match ' "$out" | sed 's/^/  /'
matches=$(grep '^match ' "$out" | cut -d' ' -f2)
n=$(echo "$matches" | grep -c . || true)

echo "== events per match ($n matches): want exactly one distinct event in each topic"
for topic in match.formed match.allocated match.completed; do
    dump=$(mktemp)
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
        --topic "$topic" --from-beginning --timeout-ms 6000 >"$dump" 2>/dev/null || true
    bad=0
    for m in $matches; do
        c=$(grep "\"match_id\":\"$m\"" "$dump" | sed -n 's/.*"event_id":"\([^"]*\)".*/\1/p' | sort -u | wc -l)
        [ "$c" -eq 1 ] || { echo "  $topic: match $m has $c events"; bad=$((bad + 1)); }
    done
    echo "  $topic: $((n - bad))/$n ok"
    [ "$bad" -eq 0 ] || fail=1
    rm -f "$dump"
done

echo "== director state"
done_count=0
for m in $matches; do
    s=$(docker compose exec -T director-db redis-cli HGET "dir:match:$m" status)
    [ "$s" = completed ] && done_count=$((done_count + 1))
done
echo "  matches completed: $done_count/$n"
[ "$done_count" -eq "$n" ] || fail=1
in_use=0
for s in $(docker compose exec -T director-db redis-cli ZRANGE dir:servers 0 -1); do
    a=$(docker compose exec -T director-db redis-cli HGET "dir:server:$s" assigned)
    in_use=$((in_use + ${a:-0}))
done
echo "  server slots still assigned: $in_use (want 0)"
[ "$in_use" -eq 0 ] || fail=1
rm -f "$out"

[ "$fail" -eq 0 ] && echo "OK" || echo "FAILURES above"
exit $fail
